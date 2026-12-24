from __future__ import annotations

import logging
import math
from typing import Any, Callable

from industrial_process_engine.aggregation.spatial import SpatialDistanceAggregator
from industrial_process_engine.config import AppConfig
from industrial_process_engine.domain import (
    EventType, ProcessEvent, SignalUpdate,
    SignalValue, TrackingStatus,
)
from industrial_process_engine.storage.sqlite import SQLiteStore
from industrial_process_engine.units import speed_to_m_s
from .position_tracker import PositionTracker
from .global_transport import GlobalTransportTracker, TransportMovement

log = logging.getLogger("industrial_process_engine.processing.process_processor")

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .lifecycle_coordinator import LifecycleCoordinator
    from .signal_coordinator import SignalAggregationCoordinator
    from .state_manager import ProcessorStateManager

class TrackingCoordinator:
    lifecycle: LifecycleCoordinator
    signals: SignalAggregationCoordinator
    checkpointing: ProcessorStateManager
    MAX_GAP_WINDOWS_PER_UPDATE = 10_000

    def __init__(
        self, config: AppConfig, store: SQLiteStore, signals: SignalAggregationCoordinator, *, clock: Callable[[], int],
    ) -> None:
        self.config = config
        self.store = store
        self._now = clock
        self.signals = signals
        self.position = (
            PositionTracker(config.position, config.speed_unit, config.signal_stale_overrides)
            if config.position is not None else None
        )
        self.spatial_enabled = bool(
            config.aggregation.enabled and config.aggregation.mode == "distance" and config.spatial is not None
        )
        self.transport = (
            GlobalTransportTracker(config.position, config.speed_unit, config.signal_stale_overrides)
            if self.spatial_enabled and config.position is not None else None
        )
        aggregation_variables = [*config.aggregation_variables, *signals._spatial_derived_variables()]
        self.spatial_aggregator = (
            SpatialDistanceAggregator(
                config.process_id, aggregation_variables, config.aggregation.interval,
                config.aggregation.stale_after_ms,
                config.spatial.line_length_m,
                stale_overrides=self.signals.derived_signals.stale_overrides,
            ) if self.spatial_enabled else None
        )
        self.spatial_drain_last_ts: int | None = None
        self.position_reset_timestamp_ms: int | None = None
        self.pending_segment_signal_timestamp_ms: int | None = None
        self.pending_segment_signal_value: Any | None = None
        self.segment_signal_initialized = False
        self.last_segment_signal_value: Any | None = None
        self.pending_segment_reset_timestamp_ms: int | None = None
        self.pending_segment_reset_value: float | None = None
        self.segment_rebase_pending = False
        self.product_rebase_pending = False
        self.last_direct_reset_timestamp_ms: int | None = None
        self.used_segment_numbers: set[int] = set()

    def _advance_spatial_to(self, timestamp_ms: int) -> None:
        if not self.spatial_enabled or self.transport is None:
            return
        draining = bool(self.lifecycle.current_product is None and self.spatial_aggregator and any(
            product.exit_coordinate_m is not None
            for product in self.spatial_aggregator.products.values()
        ))
        movement = self.transport.advance_to(timestamp_ms, force_fallback=draining)
        if movement:
            self._apply_spatial_movement(movement)

    def _apply_spatial_movement(self, movement: TransportMovement) -> None:
        assert self.spatial_aggregator is not None
        active_run_id = self.lifecycle.current_product.run_id if self.lifecycle.current_product else None
        records, drained = self.spatial_aggregator.add_movement(
            movement, self.signals.signal_state, active_run_id,
        )
        if self.transport is not None and self.transport.config.source == "speed":
            drain_records, completed = self.spatial_aggregator.advance_draining(
                movement.end_m - movement.start_m, movement.start_ts, movement.end_ts,
                self.signals.signal_state,
            )
            records.extend(drain_records)
            drained.extend(completed)
        for record in records:
            self.store.persist_window(record)
        for run_id in drained:
            self.lifecycle._finish_spatial_run(run_id, movement.end_ts)
        if records or drained:
            self.checkpointing.checkpoint(movement.end_ts)

    def _advance_spatial_drains(
        self, timestamp_ms: int, updates: list[SignalUpdate] | None = None,
    ) -> None:
        if (not self.spatial_enabled or self.spatial_aggregator is None
                or self.config.position is None or self.config.position.source == "speed"):
            return
        previous_ts = self.spatial_drain_last_ts
        self.spatial_drain_last_ts = timestamp_ms
        if previous_ts is None or timestamp_ms <= previous_ts:
            return
        draining = any(
            product.exit_coordinate_m is not None
            for product in self.spatial_aggregator.products.values()
        )
        if not draining or self.config.speed_unit is None:
            return
        speed = self.signals.signal_state.get(self.config.position.speed_signal)
        timeout = self.config.signal_stale_overrides.get(
            self.config.position.speed_signal, self.config.position.stale_after_ms,
        )
        if (
            speed is None or not speed.quality
            or timeout is not None and timestamp_ms - speed.timestamp_ms > timeout
        ):
            return
        try:
            start_speed_m_s = speed_to_m_s(
                float(speed.value), self.config.speed_unit,
            )
        except (TypeError, ValueError):
            return
        speed_update = next((
            update for update in (updates or ())
            if update.name == self.config.position.speed_signal
        ), None)
        end_speed_m_s = start_speed_m_s
        if speed_update is not None and speed_update.quality:
            try:
                end_speed_m_s = speed_to_m_s(
                    float(speed_update.value), self.config.speed_unit,
                )
            except (TypeError, ValueError):
                return
        average_speed_m_s = (start_speed_m_s + end_speed_m_s) / 2.0
        delta_m = max(0.0, average_speed_m_s) * (timestamp_ms - previous_ts) / 1000.0
        records, completed = self.spatial_aggregator.advance_draining(
            delta_m, previous_ts, timestamp_ms, self.signals.signal_state,
        )
        for record in records:
            self.store.persist_window(record)
        for run_id in completed:
            self.lifecycle._finish_spatial_run(run_id, timestamp_ms)

    def _uses_direct_reset(self) -> bool:
        return (
            self.position is not None
            and self.config.position is not None
            and self.config.position.source == "direct"
            and self.config.position.reset_ratio is not None
        )

    def _uses_product_position_reset_start(self) -> bool:
        return self._uses_direct_reset() and self.config.position.reset_scope == "product"

    def _uses_segment_reset(self) -> bool:
        if self.config.streams.product_data.segment_signal:
            return True
        return bool(
            self.position is not None
            and self.config.position is not None
            and self.config.position.reset_scope == "segment"
            and self.config.position.segment_signal
        )

    def _segment_signal_name(self) -> str | None:
        if self.config.position is not None:
            return self.config.position.segment_signal
        return self.config.streams.product_data.segment_signal

    def _reject_oversized_forward_jump(
        self, accepted: list[SignalUpdate], prior_values: dict[str, SignalValue | None],
    ) -> list[SignalUpdate]:
        if (
            self.position is None
            or self.config.position is None
            or self.config.position.source != "direct"
            or self.lifecycle.current_product is None
            or self.lifecycle._recovery_pending
            or not self.signals.aggregator.segment_active
            or self.segment_rebase_pending
            or self.product_rebase_pending
        ):
            return accepted
        filtered: list[SignalUpdate] = []
        for update in accepted:
            prior = prior_values[update.name]
            if (
                update.name != self.config.position.signal
                or not update.quality
                or prior is None
                or not prior.quality
            ):
                filtered.append(update)
                continue
            delta = float(update.value) - float(prior.value)
            gap_windows = math.ceil(max(0.0, delta) / self.config.aggregation.interval)
            if (
                delta <= self.config.position.max_forward_jump_m
                or gap_windows <= self.MAX_GAP_WINDOWS_PER_UPDATE
            ):
                filtered.append(update)
                continue
            self.position.invalidate(update.name)
            message = (
                f"Rejected direct position jump of {delta:.3f} m; "
                f"it would create {gap_windows} empty windows"
            )
            self.store.log_event(
                update.timestamp_ms, self.config.process_id, "POSITION_JUMP_REJECTED", message,
                self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
            )
            log.error(
                "%s run_id=%s product_id=%s",
                message, self.lifecycle.current_product.run_id, self.lifecycle.current_product.product_id,
            )
        return filtered

    def _direct_reset_update(
        self, accepted: list[SignalUpdate], prior_values: dict[str, SignalValue | None],
    ) -> tuple[SignalUpdate, bool] | None:
        if not self._uses_direct_reset() or self.position is None or self.config.position is None:
            return None
        update = next(
            (
                item for item in accepted
                if item.name == self.config.position.signal and item.quality
            ),
            None,
        )
        if update is None:
            return None
        previous = prior_values[update.name]
        if previous is None:
            # The first trustworthy direct reading establishes the position
            # baseline. This also permits a clean service start in either MQTT
            # retained-message order (ID first or position first).
            return (update, True) if self.lifecycle.current_product is None else None
        if not previous.quality:
            return None
        if self.position.is_direct_reset(previous.value, update.value):
            return update, False
        return None

    def _register_segment_reset(self, update: SignalUpdate, initial_baseline: bool) -> None:
        if self.position is None or self.config.position is None:
            return
        if initial_baseline:
            return
        self.last_direct_reset_timestamp_ms = update.timestamp_ms
        if self.product_rebase_pending:
            self.position.start_segment(update.timestamp_ms, float(update.value))
            self.product_rebase_pending = False
            self.checkpointing.checkpoint(update.timestamp_ms)
            return
        if self.segment_rebase_pending:
            self.position.start_segment(update.timestamp_ms, float(update.value))
            self.segment_rebase_pending = False
            self.checkpointing.checkpoint(update.timestamp_ms)
            return
        if not self.lifecycle.current_product:
            return
        self.pending_segment_reset_timestamp_ms = update.timestamp_ms
        self.pending_segment_reset_value = float(update.value)
        self._pause_current_segment(update.timestamp_ms, "position reset")
        if self.config.position.segment_start == "position_reset":
            if self._configured_segment_no() != self.signals.aggregator.segment_no:
                self._start_next_segment(update.timestamp_ms, self.pending_segment_reset_value)
            else:
                self._log_segment_waiting(update.timestamp_ms)
        elif (
            self.config.position.segment_start in {
                "segment_change_and_position_reset", "segment_change",
            }
            and self.pending_segment_signal_timestamp_ms is not None
        ):
            self._start_next_segment(
                max(update.timestamp_ms, self.pending_segment_signal_timestamp_ms),
                self.pending_segment_reset_value,
            )
        else:
            self._log_segment_waiting(update.timestamp_ms)

    def _observe_segment_signal(self, update: SignalUpdate) -> None:
        if not self.segment_signal_initialized:
            self.segment_signal_initialized = True
            self.last_segment_signal_value = update.value
            self.checkpointing.checkpoint(update.timestamp_ms)
            return
        if update.value == self.last_segment_signal_value:
            return
        self.last_segment_signal_value = update.value
        self._register_segment_signal(update)

    def _register_segment_signal(self, update: SignalUpdate) -> None:
        if not self.lifecycle.current_product or self.product_rebase_pending:
            return
        self.pending_segment_signal_timestamp_ms = update.timestamp_ms
        self.pending_segment_signal_value = update.value
        if self.config.position is None:
            self._pause_current_segment(update.timestamp_ms, f"signal {update.name} changed")
            self._start_next_segment(update.timestamp_ms, None)
            return
        if self.config.position.segment_start == "position_reset":
            if self.pending_segment_reset_timestamp_ms is not None:
                self._start_next_segment(
                    max(update.timestamp_ms, self.pending_segment_reset_timestamp_ms),
                    self.pending_segment_reset_value,
                )
            return
        self._pause_current_segment(update.timestamp_ms, f"signal {update.name} changed")
        if self.config.position.segment_start == "segment_change":
            self._start_next_segment(
                update.timestamp_ms,
                self.pending_segment_reset_value,
                wait_for_rebase=(
                    self.config.position.source == "direct"
                    and self.pending_segment_reset_timestamp_ms is None
                ),
            )
        elif (
            self.config.position.segment_start == "segment_change_and_position_reset"
            and self.pending_segment_reset_timestamp_ms is not None
        ):
            self._start_next_segment(
                max(update.timestamp_ms, self.pending_segment_reset_timestamp_ms),
                self.pending_segment_reset_value,
            )
        else:
            self._log_segment_waiting(update.timestamp_ms)

    def _pause_current_segment(self, timestamp_ms: int, reason: str) -> None:
        if not self.lifecycle.current_product or not self.signals.aggregator.segment_active:
            return
        partial = self.signals.aggregator.pause_segment(timestamp_ms)
        if partial is not None:
            self.store.persist_window(partial)
        if self.position is not None:
            self.position.pause_segment()
        self._notify_segment_end(timestamp_ms, reason)

    def _notify_segment_end(self, timestamp_ms: int, reason: str) -> None:
        self.store.log_event(
            timestamp_ms, self.config.process_id, "SEGMENT_END",
            f"Segment {self.signals.aggregator.segment_no} ended: {reason}",
            self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
        )
        log.info(
            "Ended segment segment_no=%s run_id=%s product_id=%s reason=%s",
            self.signals.aggregator.segment_no, self.lifecycle.current_product.run_id,
            self.lifecycle.current_product.product_id, reason,
        )
        self.lifecycle._notify_hook(
            "after_segment_end", self.lifecycle._hook_process(),
            self.signals.aggregator.segment_no, timestamp_ms,
        )

    def _start_next_segment(
        self, timestamp_ms: int, raw_position: float | None,
        *, wait_for_rebase: bool = False,
    ) -> None:
        if not self.lifecycle.current_product:
            return
        segment_no = self._configured_segment_no()
        if segment_no is None or segment_no == self.signals.aggregator.segment_no:
            self._log_segment_waiting(timestamp_ms)
            return
        if segment_no in self.used_segment_numbers:
            assert self.lifecycle.current_product is not None
            message = f"Segment number {segment_no} was already used in this run"
            self.store.log_event(
                timestamp_ms, self.config.process_id, "SEGMENT_START_REJECTED", message,
                self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
            )
            log.warning(
                "%s run_id=%s product_id=%s", message,
                self.lifecycle.current_product.run_id, self.lifecycle.current_product.product_id,
            )
            self.checkpointing.checkpoint(timestamp_ms)
            return
        self.signals.aggregator.start_segment(segment_no, timestamp_ms)
        self.used_segment_numbers.add(segment_no)
        if self.position is not None:
            if wait_for_rebase:
                self.position.pause_segment()
            else:
                self.position.start_segment(timestamp_ms, raw_position)
        self.segment_rebase_pending = wait_for_rebase
        self.pending_segment_signal_timestamp_ms = None
        self.pending_segment_signal_value = None
        self.pending_segment_reset_timestamp_ms = None
        self.pending_segment_reset_value = None
        self.store.log_event(
            timestamp_ms, self.config.process_id, "SEGMENT_START",
            f"Segment {segment_no} started",
            self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
        )
        log.info(
            "Started segment segment_no=%s run_id=%s product_id=%s",
            segment_no, self.lifecycle.current_product.run_id, self.lifecycle.current_product.product_id,
        )
        self.checkpointing.checkpoint(timestamp_ms)
        self.lifecycle._notify_hook(
            "after_segment_start", self.lifecycle._hook_process(), segment_no, timestamp_ms,
        )

    def _configured_segment_no(self, *, for_start: bool = False) -> int | None:
        if not self._uses_segment_reset():
            return 1
        value = None if for_start else self.pending_segment_signal_value
        if value is None:
            signal = self.signals.signal_state.get(self._segment_signal_name() or "")
            value = signal.value if signal and signal.quality else (None if for_start else self.last_segment_signal_value)
        try:
            segment_no = int(value)
        except (TypeError, ValueError):
            return None
        return segment_no if segment_no > 0 else None

    def _log_segment_waiting(self, timestamp_ms: int) -> None:
        if not self.lifecycle.current_product:
            return
        waiting_for = "valid new segment signal" if self.config.position is None else (
            "position reset" if self.pending_segment_reset_timestamp_ms is None else "segment signal"
        )
        self.store.log_event(
            timestamp_ms, self.config.process_id, "SEGMENT_WAITING",
            f"Segment transition waiting for {waiting_for}",
            self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
        )
        self.checkpointing.checkpoint(timestamp_ms)

    def _register_position_reset(self, timestamp_ms: int, initial_baseline: bool) -> None:
        if self.position_reset_timestamp_ms is not None and self.lifecycle.current_product is None:
            return
        self.position_reset_timestamp_ms = timestamp_ms
        if initial_baseline:
            self.checkpointing.checkpoint(timestamp_ms)
            return
        product_id = self.lifecycle.current_product.product_id if self.lifecycle.current_product else None
        run_id = self.lifecycle.current_product.run_id if self.lifecycle.current_product else None
        if self.lifecycle.current_product:
            self.lifecycle._complete_current(timestamp_ms, "POSITION_RESET")
        self.store.log_event(
            timestamp_ms, self.config.process_id, "POSITION_RESET",
            "Direct position counter reset detected", product_id, run_id,
        )
        log.info(
            "Detected direct position reset%s",
            f"; completed run_id={run_id} product_id={product_id}" if run_id else "",
        )
        late_binding = self.lifecycle._late_binding_config()
        if late_binding is not None and late_binding.start_on_position_reset:
            if self.lifecycle.pending_product_id and self.lifecycle.pending_product_timestamp_ms is not None:
                self.lifecycle._start_pending_after_reset()
            elif self.lifecycle.current_product is None:
                self.lifecycle._start_product(ProcessEvent(
                    EventType.PROCESS_START, timestamp_ms, source="position_reset",
                ))
        self.checkpointing.checkpoint(timestamp_ms)

    def _reconcile(self, timestamp_ms: int) -> None:
        if not self.lifecycle.current_product:
            return
        if self.config.aggregation.mode == "time":
            records = self.signals.aggregator.add_time(timestamp_ms, {})
            self.signals._persist_windows(records)
            self.checkpointing.checkpoint(timestamp_ms)
            return
        if self.position is None or self.config.position is None or self.config.position.source != "direct":
            return
        live = self.signals.signal_state.get(self.config.position.signal)
        if not live or not live.quality:
            return
        movement = self.position.observe(self.config.position.signal, live.value, live.timestamp_ms)
        if not movement:
            return
        records = self.signals.aggregator.add_movement(
            movement.start_m, movement.end_m, movement.start_ts, movement.end_ts, {},
            movement.status if movement.status == TrackingStatus.LOST else TrackingStatus.OK,
        )
        self.signals._persist_windows(records)
        self.checkpointing.checkpoint(timestamp_ms)

    def reset(self) -> None:
        self.position = (
            PositionTracker(self.config.position, self.config.speed_unit, self.config.signal_stale_overrides)
            if self.config.position is not None else None
        )
        if self.spatial_enabled:
            assert self.config.position is not None
            variables = [*self.config.aggregation_variables, *self.signals._spatial_derived_variables()]
            self.transport = GlobalTransportTracker(
                self.config.position, self.config.speed_unit,
                self.config.signal_stale_overrides,
            )
            self.spatial_aggregator = SpatialDistanceAggregator(
                self.config.process_id, variables, self.config.aggregation.interval,
                self.config.aggregation.stale_after_ms,
                self.config.spatial.line_length_m,
                stale_overrides=self.signals.derived_signals.stale_overrides,
            )
            self.spatial_drain_last_ts = None
        self.position_reset_timestamp_ms = None
        self.pending_segment_signal_timestamp_ms = None
        self.pending_segment_signal_value = None
        self.segment_signal_initialized = False
        self.last_segment_signal_value = None
        self.pending_segment_reset_timestamp_ms = None
        self.pending_segment_reset_value = None
        self.segment_rebase_pending = False
        self.product_rebase_pending = False
        self.last_direct_reset_timestamp_ms = None
        self.used_segment_numbers.clear()

    def restore(self, payload: dict[str, Any]) -> None:
        lifecycle = payload.get("lifecycle", {})
        has_active_product = "products" in payload
        self.position_reset_timestamp_ms = lifecycle.get("position_reset_timestamp_ms")
        self.pending_segment_signal_timestamp_ms = lifecycle.get("pending_segment_signal_timestamp_ms")
        self.pending_segment_signal_value = lifecycle.get("pending_segment_signal_value")
        self.segment_signal_initialized = bool(lifecycle.get("segment_signal_initialized", False))
        self.last_segment_signal_value = lifecycle.get("last_segment_signal_value")
        self.pending_segment_reset_timestamp_ms = lifecycle.get("pending_segment_reset_timestamp_ms")
        self.pending_segment_reset_value = lifecycle.get("pending_segment_reset_value")
        self.segment_rebase_pending = bool(lifecycle.get("segment_rebase_pending", False))
        self.product_rebase_pending = bool(lifecycle.get("product_rebase_pending", False))
        self.last_direct_reset_timestamp_ms = lifecycle.get("last_direct_reset_timestamp_ms")
        self.used_segment_numbers = {
            int(value) for value in lifecycle.get("used_segment_numbers", [])
        }
        if self.position is not None:
            position = payload["position"]
            self.position.restore(
                position["position_m"], position.get("raw_position"), position.get("last_ts"), position["status"],
                position.get("speed_m_s", 0.0), position.get("speed_valid", False),
                position.get("speed_path_m"), position.get("furthest_position_m"), has_active_product,
            )
        if self.transport is not None and self.spatial_aggregator is not None:
            self.transport.restore(payload.get("transport", {}))
            self.spatial_aggregator.restore(payload.get("spatial_aggregator", {}))
            self.spatial_drain_last_ts = payload.get("spatial_drain_last_ts")

    def reconcile_segment(self) -> None:
        if self._uses_segment_reset() and (
            not self.signals.aggregator.segment_active
            or self.segment_rebase_pending
            or self.product_rebase_pending
        ):
            assert self.position is not None
            self.position.pause_segment()

    def checkpoint_flags(self) -> dict[str, Any]:
        return {
                "position_reset_timestamp_ms": self.position_reset_timestamp_ms,
                "pending_segment_signal_timestamp_ms": self.pending_segment_signal_timestamp_ms,
                "pending_segment_signal_value": self.pending_segment_signal_value,
                "segment_signal_initialized": self.segment_signal_initialized,
                "last_segment_signal_value": self.last_segment_signal_value,
                "pending_segment_reset_timestamp_ms": self.pending_segment_reset_timestamp_ms,
                "pending_segment_reset_value": self.pending_segment_reset_value,
                "segment_rebase_pending": self.segment_rebase_pending,
                "product_rebase_pending": self.product_rebase_pending,
                "last_direct_reset_timestamp_ms": self.last_direct_reset_timestamp_ms,
                "used_segment_numbers": sorted(self.used_segment_numbers),
        }

    def snapshot(self) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if self.position is not None:
            payload["position"] = {
                "position_m": self.position.position_m, "raw_position": self.position.raw_position,
                "last_ts": self.position.last_ts, "status": str(self.position.status),
                "speed_m_s": self.position.speed_m_s, "speed_valid": self.position.speed_valid,
                "speed_path_m": self.position.speed_path_m,
                "furthest_position_m": self.position.furthest_position_m,
            }
        if self.transport is not None and self.spatial_aggregator is not None:
            payload["transport"] = self.transport.snapshot()
            payload["spatial_aggregator"] = self.spatial_aggregator.snapshot()
            payload["spatial_drain_last_ts"] = self.spatial_drain_last_ts
        return payload

    def start_product(self, event: ProcessEvent, initial_segment_no: int | None,
                      boundary_rebased: bool, had_current: bool, product_ids: list[str], run_id: str) -> None:
        self.position_reset_timestamp_ms = None
        self.pending_segment_signal_timestamp_ms = None
        self.pending_segment_signal_value = None
        self.segment_signal_initialized = False
        self.last_segment_signal_value = None
        if self._uses_segment_reset() and self._segment_signal_name():
            live_segment = self.signals.signal_state.get(self._segment_signal_name())
            if live_segment and live_segment.quality:
                self.segment_signal_initialized = True
                self.last_segment_signal_value = live_segment.value
        self.pending_segment_reset_timestamp_ms = None
        self.pending_segment_reset_value = None
        self.segment_rebase_pending = False
        self.product_rebase_pending = False
        self.used_segment_numbers = {initial_segment_no or 1}
        start_position_m = 0.0
        if event.source == "startup" and self.config.position is not None:
            live_position = self.signals.signal_state.get(self.config.position.signal)
            if live_position and live_position.quality:
                start_position_m = max(0.0, float(live_position.value))
        if self.position is not None and not self.spatial_enabled:
            assert self.config.position is not None
            if self.config.position.source == "direct":
                live_position = self.signals.signal_state.get(self.config.position.signal)
                if live_position and live_position.quality:
                    self.position.raw_position = float(live_position.value)
            self.position.start_product(event.timestamp_ms)
            self.position.position_m = start_position_m
            self.position.speed_path_m = start_position_m
            self.position.furthest_position_m = start_position_m
            if (self._uses_segment_reset() and not boundary_rebased
                    and (had_current or (initial_segment_no == 1 and event.source != "startup"
                                         and self.position.raw_position is not None
                                         and self.position.raw_position > 0))):
                self.position.pause_segment()
                self.product_rebase_pending = True
        if self.spatial_enabled:
            assert self.spatial_aggregator is not None and self.transport is not None
            self.spatial_aggregator.start(
                run_id, product_ids[0], event.timestamp_ms, self.transport.position_m,
                start_position_m,
            )
        else:
            self.signals.aggregator.start(
                run_id, product_ids[0], event.timestamp_ms, initial_segment_no or 1,
                start_position_m,
            )

    def clear_product(self) -> None:
        if self.position is not None:
            self.position.end_product()
        self.pending_segment_signal_timestamp_ms = None
        self.pending_segment_signal_value = None
        self.segment_signal_initialized = False
        self.last_segment_signal_value = None
        self.pending_segment_reset_timestamp_ms = None
        self.pending_segment_reset_value = None
        self.segment_rebase_pending = False
        self.product_rebase_pending = False
        self.used_segment_numbers.clear()

    def complete_rebase(self) -> None:
        self.segment_rebase_pending = False
        self.product_rebase_pending = False

    def discard_run(self, run_id: str) -> None:
        if self.spatial_aggregator is not None and run_id in self.spatial_aggregator.products:
            self.spatial_aggregator.remove(run_id)
