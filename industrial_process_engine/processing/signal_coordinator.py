from __future__ import annotations

import logging
from dataclasses import asdict, replace
from typing import Any, Callable, Mapping

from industrial_process_engine.aggregation.aggregator import Aggregator, NullProductAggregator
from industrial_process_engine.aggregation.process_time import ProcessTimeAggregator
from industrial_process_engine.config import AppConfig
from industrial_process_engine.domain import (
    ServiceState, SignalBatch, SignalUpdate,
    SignalValue, WindowRecord,
)
from industrial_process_engine.storage.sqlite import SQLiteStore
from .derived_signals import DerivedSignal, DerivedSignalEngine
from .consumption import ConsumptionAllocator, ConsumptionMetric

log = logging.getLogger("industrial_process_engine.processing.process_processor")

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .lifecycle_coordinator import LifecycleCoordinator
    from .tracking_coordinator import TrackingCoordinator
    from .state_manager import ProcessorStateManager

class SignalAggregationCoordinator:
    lifecycle: LifecycleCoordinator
    tracking: TrackingCoordinator
    checkpointing: ProcessorStateManager

    def __init__(
        self, config: AppConfig, store: SQLiteStore, *,
        derived_signals: Mapping[str, DerivedSignal] | None = None,
        consumption_metrics: Mapping[str, ConsumptionMetric] | None = None,
        clock: Callable[[], int],
    ) -> None:
        self.config = config
        self.store = store
        self._now = clock
        self.signal_state: dict[str, SignalValue] = {}
        self.observed_signals: set[str] = set()
        self.derived_signals = DerivedSignalEngine(
            derived_signals, config.signal_names, stale_after_ms=config.process.stale_after_ms,
            clock_skew_tolerance_ms=config.process.clock_skew_tolerance_ms,
            stale_overrides={
                **config.signal_stale_overrides,
                **{
                    name: signal.semantic.stale_after_ms
                    for name, signal in dict(derived_signals or {}).items()
                    if signal.semantic and "stale_after_ms" in signal.semantic.model_fields_set
                },
            },
        )
        derived_variables = self._spatial_derived_variables()
        aggregation_variables = [*config.aggregation_variables, *derived_variables]
        self._validate_output_variables("product_data", aggregation_variables, config.aggregation.enabled)
        self.aggregator = (
            Aggregator(
                config.process_id, aggregation_variables, config.aggregation.mode,
                config.aggregation.interval, config.aggregation.stale_after_ms,
                stale_overrides=self.derived_signals.stale_overrides,
            ) if config.aggregation.enabled else NullProductAggregator()
        )
        time_variables = [*config.process_time_variables, *self.derived_signals.process_time_variables]
        time_stream = config.streams.process_data_time
        self._validate_output_variables("process_data_time", time_variables, time_stream.enabled)
        self.process_time_aggregator = (
            ProcessTimeAggregator(
                config.process_id, time_variables, time_stream.interval_s or 1.0,
                time_stream.stale_after_ms, time_stream.when, time_stream.hold_after_s,
                stale_overrides=self.derived_signals.stale_overrides,
            ) if time_stream.enabled else None
        )
        self.consumption = ConsumptionAllocator(config.process_id, consumption_metrics)

    @staticmethod
    def _validate_output_variables(name: str, variables: list[Any], enabled: bool) -> None:
        output_names = [variable.name for variable in variables]
        duplicates = sorted({item for item in output_names if output_names.count(item) > 1})
        if duplicates:
            raise ValueError(f"{name} output names must be unique: {duplicates}")
        if enabled and not output_names:
            raise ValueError(f"enabled {name} requires at least one mapped or derived output")

    def _spatial_derived_variables(self) -> list[Any]:
        variables = self.derived_signals.aggregation_variables
        station_names = set(self.config.spatial.stations) if self.config.spatial else set()
        origin = self.config.spatial.origin if self.config.spatial else None
        for signal in self.derived_signals.derived_signals.values():
            if self.config.aggregation.mode != "distance" and (
                signal.station is not None or signal.spatial_offset_m is not None
            ):
                raise ValueError("derived signal spatial location is only valid for distance aggregation")
            if self.config.spatial is None and (
                signal.station is not None or signal.spatial_offset_m is not None
            ):
                raise ValueError(
                    f"derived signal {signal.name} spatial location requires spatial configuration"
                )
            if signal.station is not None and signal.station != origin and signal.station not in station_names:
                raise ValueError(f"unknown station for derived signal {signal.name}: {signal.station}")
            offset = signal.spatial_offset_m
            if offset is None and signal.station is not None and self.config.spatial is not None:
                offset = 0.0 if signal.station == origin else self.config.spatial.stations[signal.station].offset_m
            for variable in variables:
                if variable.source_name == signal.name:
                    variable.spatial_offset_m = offset or 0.0
        return variables

    def next_time_boundary_ms(self) -> int | None:
        if self.lifecycle.service_state != ServiceState.RUNNING or self.lifecycle.awaiting_live_confirmation:
            return None
        boundaries = [
            value for value in (
                self.aggregator.next_boundary_ms(), self.lifecycle.product_fields.next_due_ms(),
                self.consumption.next_boundary_ms(),
                self.process_time_aggregator.next_boundary_ms() if self.process_time_aggregator else None,
            ) if value is not None
        ]
        late_binding = self.lifecycle._late_binding_config()
        if (
            late_binding is not None and late_binding.timeout_s is not None
            and self.lifecycle.provisional_run_id is not None and self.lifecycle.current_product is not None
            and not self.lifecycle.late_binding_timeout_reported
        ):
            boundaries.append(
                self.lifecycle.current_product.start_ts + int(late_binding.timeout_s * 1000)
            )
        if (
            self.tracking.transport is not None and self.tracking.spatial_aggregator is not None
            and self.tracking.spatial_aggregator.products and self.tracking.transport.speed_valid
            and self.config.position is not None
            and (self.config.position.source == "speed" or self.config.position.fallback_to_speed)
            and self.tracking.transport.last_ts is not None
        ):
            boundaries.append(self.tracking.transport.last_ts + 1_000)
        return min(boundaries, default=None)

    def _advance_consumption(self, timestamp_ms: int, reason: str) -> None:
        run_id = self.lifecycle.current_product.run_id if self.lifecycle.current_product else None
        self.consumption.advance(
            timestamp_ms, run_id, self.lifecycle.current_products, self.signal_state, reason=reason,
        )

    def _apply_snapshot(self, snapshot: SignalBatch) -> None:
        if self.tracking.spatial_enabled and self.tracking.transport is not None:
            movement = self.tracking.transport.process_group(
                snapshot.timestamp_ms, snapshot.updates, self.signal_state,
                force_fallback=bool(self.lifecycle.current_product is None and self.tracking.spatial_aggregator and any(
                    product.exit_coordinate_m is not None
                    for product in self.tracking.spatial_aggregator.products.values()
                )),
            )
            if movement:
                self.tracking._apply_spatial_movement(movement)
        self._apply_signal_values(snapshot.updates)
        derived = self.derived_signals.evaluate(self.signal_state, snapshot.timestamp_ms)
        self._apply_signal_values(derived)
        changed_signals = {update.name for update in (*snapshot.updates, *derived)}
        changed_fields = self.lifecycle.product_fields.project_inputs(
            self.lifecycle.current_products, self.signal_state, changed_signals, snapshot.timestamp_ms,
        )
        self.lifecycle._evaluate_product_fields(
            snapshot.timestamp_ms, changed_fields=changed_fields,
            changed_signals=changed_signals,
        )
        for error in snapshot.errors:
            self.store.log_event(
                snapshot.timestamp_ms, self.config.process_id, "OPCUA_READ_WARNING", error[:500],
                self.lifecycle.current_product.product_id if self.lifecycle.current_product else None,
                self.lifecycle.current_product.run_id if self.lifecycle.current_product else None,
            )

    def _apply_signal_values(self, updates: list[SignalUpdate] | tuple[SignalUpdate, ...]) -> None:
        for update in updates:
            self.observed_signals.add(update.name)
            self.signal_state[update.name] = SignalValue(update.value, update.quality, update.timestamp_ms)
            if update.name in self.durable_signal_names:
                self.store.save_signal_state(
                    self.config.process_id, update.name, update.value, update.quality, update.timestamp_ms,
                )

    def _advance_time(self, timestamp_ms: int, signals: dict[str, SignalValue] | None = None) -> None:
        if not self.lifecycle.current_product or self.lifecycle.awaiting_live_confirmation:
            return
        records = []
        if self.config.aggregation.mode == "time":
            records = self.aggregator.add_time(
                timestamp_ms, self.signal_state if signals is None else signals,
            )
            self._persist_windows(records)
        self.lifecycle._evaluate_product_fields(timestamp_ms)
        if records:
            self.checkpointing.checkpoint(timestamp_ms)

    def _advance_process_time(self, timestamp_ms: int) -> None:
        if self.process_time_aggregator is None:
            return
        cursor = self.process_time_aggregator.cursor_ms
        if cursor is not None and timestamp_ms <= cursor:
            return
        signals = self.signal_state
        condition = self.process_time_aggregator.condition
        if condition is not None:
            signals = {name: value for name, value in signals.items()
                       if name not in condition.names or name in self.observed_signals}
        records = self.process_time_aggregator.advance(timestamp_ms, signals)
        for record in records:
            self.store.persist_process_time(record)
        self.store.save_process_time_checkpoint(
            self.config.process_id, self.process_time_aggregator.snapshot(), timestamp_ms,
        )

    def _persist_windows(self, records: list[WindowRecord]) -> None:
        for record in records:
            for product_record in self._windows_for_products(record):
                self.store.persist_window(product_record)

    def _windows_for_products(self, record: WindowRecord) -> tuple[WindowRecord, ...]:
        return tuple(
            replace(record, product_id=product.product_id)
            for product in self.lifecycle.current_products
        )

    @staticmethod
    def _window_mapping(record: WindowRecord) -> dict[str, Any]:
        result = asdict(record)
        values = result.pop("values")
        result.update(values)
        result["quality"] = str(record.quality)
        return result

    def configure_durable_signals(self) -> None:
        self.durable_signal_names = set(self.lifecycle.product_fields.durable_signal_names)
        self.durable_signal_names.update(metric.source_signal for metric in self.consumption.metrics.values())
        if self.config.lifecycle.product_id is not None:
            self.durable_signal_names.add(self.config.lifecycle.product_id.signal)
        if self.config.position is not None and self.config.position.segment_signal is not None:
            self.durable_signal_names.add(self.config.position.segment_signal)

    def reset(self) -> None:
        variables = [
            *self.config.aggregation_variables, *self._spatial_derived_variables(),
        ]
        time_stream = self.config.streams.process_data_time
        time_variables = [
            *self.config.process_time_variables,
            *self.derived_signals.process_time_variables,
        ]
        self.signal_state.clear()
        self.observed_signals.clear()
        self.aggregator = (
            Aggregator(
                self.config.process_id, variables, self.config.aggregation.mode,
                self.config.aggregation.interval, self.config.aggregation.stale_after_ms,
                stale_overrides=self.derived_signals.stale_overrides,
            ) if self.config.aggregation.enabled else NullProductAggregator()
        )
        self.process_time_aggregator = (
            ProcessTimeAggregator(
                self.config.process_id, time_variables, time_stream.interval_s or 1.0,
                time_stream.stale_after_ms, time_stream.when, time_stream.hold_after_s,
                stale_overrides=self.derived_signals.stale_overrides,
            ) if time_stream.enabled else None
        )
        self.consumption = ConsumptionAllocator(self.config.process_id, self.consumption.metrics)

    def restore(self, payload: dict[str, Any]) -> None:
        self.signal_state = {
            name: SignalValue(**value) for name, value in payload.get("signals", {}).items()
        }
        self.consumption.restore(payload.get("consumption", {}))
        if "products" in payload:
            self.aggregator.restore(payload["aggregator"])

    def snapshot(self) -> dict[str, Any]:
        payload = {
            "signals": {name: asdict(value) for name, value in self.signal_state.items()},
            "consumption": self.consumption.snapshot(),
        }
        if self.lifecycle.current_product:
            payload["aggregator"] = self.aggregator.snapshot()
        return payload

    def clear_product(self) -> None:
        self.aggregator.run_id = None
        self.aggregator.product_id = None
        self.aggregator.segment_active = False

    def merge_durable_signals(self, durable_signals: Mapping[str, SignalValue]) -> None:
        for name, value in durable_signals.items():
            current = self.signal_state.get(name)
            if current is None or value.timestamp_ms >= current.timestamp_ms:
                self.signal_state[name] = value
