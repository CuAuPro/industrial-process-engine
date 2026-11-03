from __future__ import annotations

import logging
import time
from typing import Any, Callable, Mapping

from industrial_process_engine.config import AppConfig
from industrial_process_engine.domain import (
    ControlCommand, EventType, LifecycleSnapshot, ProcessEvent, ServiceState, SignalBatch, SignalUpdate,
    SignalValue, TimeTick, TrackingStatus,
)
from industrial_process_engine.storage.sqlite import SQLiteStore
from industrial_process_engine.input.opcua_client import OpcUaClient
from industrial_process_engine.hooks import ProcessHooks
from .derived_signals import DerivedSignal
from .product_fields import ProductField
from .consumption import ConsumptionMetric
from .run_id import generate_run_id
from industrial_process_engine.lifecycle import LifecyclePolicy
from .tracking_coordinator import TrackingCoordinator
from .lifecycle_coordinator import LifecycleCoordinator
from .state_manager import ProcessorStateManager
from .signal_coordinator import SignalAggregationCoordinator

log = logging.getLogger(__name__)


class ProcessProcessor:
    """Single writer: dispatches inputs to components that own their state."""


    def __init__(
        self, config: AppConfig, store: SQLiteStore,
        derived_signals: Mapping[str, DerivedSignal] | None = None,
        product_fields: Mapping[str, ProductField] | None = None,
        run_id_factory: Callable[[int], str] = generate_run_id,
        opcua_client: OpcUaClient | None = None,
        hooks: ProcessHooks | None = None,
        consumption_metrics: Mapping[str, ConsumptionMetric] | None = None,
        lifecycle_policy: LifecyclePolicy | None = None,
    ) -> None:
        self.config = config
        self.store = store
        clock = lambda: self._now()
        self.signals = SignalAggregationCoordinator(
            config, store, derived_signals=derived_signals,
            consumption_metrics=consumption_metrics, clock=clock,
        )
        self.tracking = TrackingCoordinator(config, store, self.signals, clock=clock)
        self.lifecycle = LifecycleCoordinator(
            config, store, self.signals, self.tracking, product_fields=product_fields,
            run_id_factory=run_id_factory, opcua_client=opcua_client, hooks=hooks,
            lifecycle_policy=lifecycle_policy, clock=clock,
        )
        self.checkpointing = ProcessorStateManager(
            config, store, self.lifecycle, self.tracking, self.signals, clock=clock,
        )
        self.signals.lifecycle = self.lifecycle
        self.signals.tracking = self.tracking
        self.signals.checkpointing = self.checkpointing
        self.tracking.lifecycle = self.lifecycle
        self.tracking.checkpointing = self.checkpointing
        self.lifecycle.checkpointing = self.checkpointing
        self.signals.configure_durable_signals()

    def start(self) -> None:
        self.lifecycle.start()

    def checkpoint(self, timestamp_ms: int | None = None) -> None:
        self.checkpointing.checkpoint(timestamp_ms)

    def reset_after_storage_reset(self) -> None:
        self.checkpointing.reset_after_storage_reset()

    def status(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.checkpointing.status(*args, **kwargs)

    def next_time_boundary_ms(self) -> int | None:
        return self.signals.next_time_boundary_ms()

    def handle(
        self,
        item: LifecycleSnapshot | SignalBatch | SignalUpdate | ProcessEvent | ControlCommand | TimeTick,
    ) -> None:
        if isinstance(item, ControlCommand):
            self.lifecycle._control(item)
            return
        if self.lifecycle.service_state != ServiceState.RUNNING:
            return
        if isinstance(item, LifecycleSnapshot):
            self.lifecycle._event(item.event, item.signals)
        elif isinstance(item, SignalBatch):
            self._signal_batch(item)
        elif isinstance(item, SignalUpdate):
            self._signal_batch(SignalBatch((item,), item.timestamp_ms, item.topic))
        elif isinstance(item, TimeTick):
            self.signals._advance_process_time(item.timestamp_ms)
            consumption_boundary = self.signals.consumption.next_boundary_ms()
            if consumption_boundary is not None and consumption_boundary <= item.timestamp_ms:
                self.signals._advance_consumption(item.timestamp_ms, "TICK")
            self.tracking._advance_spatial_drains(item.timestamp_ms)
            self.tracking._advance_spatial_to(item.timestamp_ms)
            self.signals._advance_time(item.timestamp_ms)
            self.lifecycle._check_late_binding_timeout(item.timestamp_ms)
        else:
            self.lifecycle._event(item)

    @property
    def model_controller(self):
        return self.lifecycle.model_controller

    @property
    def service_state(self):
        return self.lifecycle.service_state

    @property
    def current_product(self):
        return self.lifecycle.current_product

    @property
    def current_products(self):
        return self.lifecycle.current_products

    @property
    def product_fields(self):
        return self.lifecycle.product_fields

    @property
    def lifecycle_revision(self):
        return self.lifecycle.lifecycle_revision

    @property
    def hooks(self):
        return self.lifecycle.hooks

    @property
    def hook_services(self):
        return self.lifecycle.hook_services

    @property
    def restart_requested(self):
        return self.lifecycle.restart_requested

    @property
    def awaiting_live_confirmation(self):
        return self.lifecycle.awaiting_live_confirmation

    @property
    def pending_product_id(self):
        return self.lifecycle.pending_product_id

    @property
    def position(self):
        return self.tracking.position

    @property
    def spatial_enabled(self):
        return self.tracking.spatial_enabled

    @property
    def transport(self):
        return self.tracking.transport

    @property
    def spatial_aggregator(self):
        return self.tracking.spatial_aggregator

    @property
    def spatial_contexts(self):
        return self.lifecycle.spatial_contexts

    @property
    def position_reset_timestamp_ms(self):
        return self.tracking.position_reset_timestamp_ms

    @property
    def pending_segment_signal_value(self):
        return self.tracking.pending_segment_signal_value

    @property
    def segment_rebase_pending(self):
        return self.tracking.segment_rebase_pending

    @property
    def product_rebase_pending(self):
        return self.tracking.product_rebase_pending

    @property
    def signal_state(self):
        return self.signals.signal_state

    @property
    def observed_signals(self):
        return self.signals.observed_signals

    @property
    def derived_signals(self):
        return self.signals.derived_signals

    @property
    def aggregator(self):
        return self.signals.aggregator

    @property
    def process_time_aggregator(self):
        return self.signals.process_time_aggregator

    @property
    def consumption(self):
        return self.signals.consumption

    @service_state.setter
    def service_state(self, value: ServiceState) -> None:
        self.lifecycle.set_service_state(value)

    @staticmethod
    def _now() -> int:
        return time.time_ns() // 1_000_000

    def _signal_batch(self, batch: SignalBatch) -> None:
        timestamps = sorted({update.timestamp_ms for update in batch.updates})
        if len(timestamps) > 1:
            for timestamp in timestamps:
                updates = tuple(update for update in batch.updates if update.timestamp_ms == timestamp)
                self._signal_batch(SignalBatch(updates, timestamp, batch.source, batch.reason, batch.errors))
            return
        run_id_before_batch = self.lifecycle.current_product.run_id if self.lifecycle.current_product else None
        previous_signal_state = dict(self.signals.signal_state)
        accepted: list[SignalUpdate] = []
        prior_values: dict[str, SignalValue | None] = {}
        for update in batch.updates:
            prior = self.signals.signal_state.get(update.name)
            if prior and update.timestamp_ms < prior.timestamp_ms and batch.reason != "disconnect":
                log.warning("Ignoring out-of-order signal %s at %s", update.name, update.timestamp_ms)
                continue
            accepted.append(update)
            prior_values[update.name] = prior
        if not accepted:
            return
        self.signals._advance_process_time(batch.timestamp_ms)
        accepted = self.tracking._reject_oversized_forward_jump(accepted, prior_values)
        if not accepted:
            return
        self.signals._advance_consumption(batch.timestamp_ms, "SOURCE_UPDATE")
        self.tracking._advance_spatial_drains(batch.timestamp_ms, accepted)
        reset_update: SignalUpdate | None = None
        reset_candidate = self.tracking._direct_reset_update(accepted, prior_values)
        if reset_candidate is not None and not self.lifecycle.awaiting_live_confirmation:
            reset_update, initial_baseline = reset_candidate
        if self.tracking.spatial_enabled:
            assert self.tracking.transport is not None
            movement = self.tracking.transport.process_group(
                batch.timestamp_ms, accepted, self.signals.signal_state,
                force_fallback=bool(self.lifecycle.current_product is None and self.tracking.spatial_aggregator and any(
                    product.exit_coordinate_m is not None
                    for product in self.tracking.spatial_aggregator.products.values()
                )),
            )
            if movement:
                self.tracking._apply_spatial_movement(movement)
            if reset_candidate is not None and not self.lifecycle.awaiting_live_confirmation:
                if self.tracking._uses_segment_reset():
                    self.tracking._register_segment_reset(reset_update, initial_baseline)
                else:
                    self.tracking._register_position_reset(reset_update.timestamp_ms, initial_baseline)
        elif self.config.aggregation.mode == "time" and not self.lifecycle.awaiting_live_confirmation:
            self.signals._advance_time(batch.timestamp_ms)
        elif self.tracking.position is not None:
            if reset_candidate is not None and not self.lifecycle.awaiting_live_confirmation:
                if self.tracking._uses_segment_reset():
                    self.tracking._register_segment_reset(reset_update, initial_baseline)
                else:
                    self.tracking._register_position_reset(reset_update.timestamp_ms, initial_baseline)
            for update in accepted:
                if not update.quality:
                    self.tracking.position.invalidate(update.name)
                if update.quality and not self.lifecycle.awaiting_live_confirmation:
                    if reset_update is update and self.lifecycle._is_current_provisional():
                        self.tracking.position.start_segment(update.timestamp_ms, float(update.value))
                        continue
                    if (
                        self.config.position is not None
                        and update.name == self.config.position.signal
                        and (self.tracking.segment_rebase_pending or self.tracking.product_rebase_pending)
                    ):
                        if reset_update is update:
                            self.tracking.position.start_segment(update.timestamp_ms, float(update.value))
                            self.tracking.complete_rebase()
                            self.checkpointing.checkpoint(update.timestamp_ms)
                        continue
                    movement = self.tracking.position.observe(update.name, update.value, update.timestamp_ms)
                    if movement and self.lifecycle.current_product:
                        records = self.signals.aggregator.add_movement(
                            movement.start_m, movement.end_m, movement.start_ts, movement.end_ts,
                            {} if movement.signal_gap else self.signals.signal_state, movement.status,
                        )
                        self.signals._persist_windows(records)
                        if records:
                            self.checkpointing.checkpoint(update.timestamp_ms)
                        if movement.status == TrackingStatus.LOST:
                            self.store.log_event(
                                update.timestamp_ms, self.config.process_id, "TRACKING_LOST",
                                "Material position became unreliable", self.lifecycle.current_product.product_id,
                                self.lifecycle.current_product.run_id,
                            )

        self.signals._apply_signal_values(accepted)
        derived = self.signals.derived_signals.evaluate(self.signals.signal_state, batch.timestamp_ms)
        self.signals._apply_signal_values(derived)
        self.signals._advance_consumption(batch.timestamp_ms, "SOURCE_UPDATE")
        changed_signals = {update.name for update in (*accepted, *derived)}
        changed_fields = self.lifecycle.product_fields.project_inputs(
            self.lifecycle.current_products, self.signals.signal_state, changed_signals, batch.timestamp_ms,
        )
        self.lifecycle._evaluate_product_fields(
            batch.timestamp_ms, changed_fields=changed_fields,
            changed_signals=changed_signals,
        )
        for error in batch.errors:
            self.store.log_event(
                batch.timestamp_ms, self.config.process_id, "INPUT_BATCH_WARNING", error[:500],
                self.lifecycle.current_product.product_id if self.lifecycle.current_product else None,
                self.lifecycle.current_product.run_id if self.lifecycle.current_product else None,
            )

        mapped_events: list[ProcessEvent] = []
        for update in accepted if self.lifecycle.lifecycle_policy is None else ():
            mapping = self.config.mapping_by_name.get(update.name)
            if not mapping or not update.quality or not (mapping.true_event or mapping.false_event):
                continue
            prior = prior_values[update.name]
            level = bool(update.value)
            changed = prior is None or not prior.quality or bool(prior.value) != level
            if changed or self.lifecycle.awaiting_live_confirmation:
                event_type = mapping.true_event if level else mapping.false_event
                if event_type:
                    mapped_events.append(ProcessEvent(event_type, update.timestamp_ms, source="explicit"))
        product_config = self.config.lifecycle.product_id
        product_update = next(
            (
                update for update in accepted
                if product_config is not None and update.name == product_config.signal
            ),
            None,
        )
        product_id = self.config.lifecycle.product_id
        if product_update is not None and product_id is not None and self.lifecycle.lifecycle_policy is None:
            previous_id = self.lifecycle._normalized_product_id(prior_values[product_update.name])
            current_id = self.lifecycle._normalized_product_id(self.signals.signal_state[product_update.name])
            changed = current_id and current_id != previous_id and (
                self.lifecycle.current_product is None or current_id != self.lifecycle.current_product.product_id
            )
            if changed and current_id and self.lifecycle._is_current_provisional():
                self.lifecycle._bind_current_product(current_id, product_update.timestamp_ms)
            elif previous_id and not current_id and self.lifecycle._is_current_provisional():
                self.store.log_event(
                    product_update.timestamp_ms, self.config.process_id,
                    "PRODUCT_ID_CLEAR_IGNORED",
                    "Ignored stale product-ID clear while waiting for late binding",
                    self.lifecycle.current_product.product_id, self.lifecycle.current_product.run_id,
                )
                self.checkpointing.checkpoint(product_update.timestamp_ms)
            elif changed and current_id and self.lifecycle.current_product is None and self.lifecycle._bind_unresolved_run(
                current_id, product_update.timestamp_ms,
            ):
                pass
            elif changed and current_id and self.lifecycle._uses_late_binding() and self.lifecycle.current_product is None:
                self.lifecycle.set_pending_product(current_id, product_update.timestamp_ms)
                if product_id.on_change is not None and not self.tracking._uses_product_position_reset_start():
                    event_product_id = (
                        previous_id if product_id.on_change == EventType.PROCESS_END else current_id
                    )
                    self.lifecycle._event(ProcessEvent(
                        product_id.on_change, product_update.timestamp_ms,
                        event_product_id, source="explicit",
                    ))
                if self.tracking._uses_product_position_reset_start():
                    self.lifecycle._start_pending_after_reset()
                self.checkpointing.checkpoint(product_update.timestamp_ms)
            elif (
                self.lifecycle.awaiting_live_confirmation and self.lifecycle.current_product and current_id
                and current_id == self.lifecycle.current_product.product_id
            ):
                self.lifecycle._event(ProcessEvent(
                    EventType.PROCESS_START, product_update.timestamp_ms, current_id, source="explicit",
                ))
            elif changed and self.tracking._uses_product_position_reset_start():
                self.lifecycle.set_pending_product(current_id, product_update.timestamp_ms)
                if self.lifecycle.current_product:
                    self.lifecycle._event(ProcessEvent(
                        EventType.PROCESS_END, product_update.timestamp_ms,
                        previous_id or self.lifecycle.current_product.product_id, source="explicit",
                    ))
                self.lifecycle._start_pending_after_reset()
                self.checkpointing.checkpoint(product_update.timestamp_ms)
            elif previous_id and not current_id and self.tracking._uses_product_position_reset_start():
                self.lifecycle.set_pending_product(None, None)
                if self.lifecycle.current_product and product_id.on_clear is not None:
                    self.lifecycle._event(ProcessEvent(
                        product_id.on_clear, product_update.timestamp_ms, previous_id, source="explicit",
                    ))
                self.checkpointing.checkpoint(product_update.timestamp_ms)
            else:
                reconcile_start = (
                    current_id and self.lifecycle.awaiting_live_confirmation
                    and product_id.on_change == EventType.PROCESS_START
                )
                if (changed or reconcile_start) and product_id.on_change is not None:
                    event_product_id = previous_id if product_id.on_change == EventType.PROCESS_END else current_id
                    self.lifecycle._event(ProcessEvent(
                        product_id.on_change, product_update.timestamp_ms, event_product_id, source="explicit",
                    ))
                elif previous_id and not current_id and product_id.on_clear is not None:
                    self.lifecycle._event(ProcessEvent(
                        product_id.on_clear, product_update.timestamp_ms, previous_id, source="explicit",
                    ))
        if reset_update is not None and self.tracking._uses_product_position_reset_start():
            self.lifecycle._start_pending_after_reset()
            self.checkpointing.checkpoint(reset_update.timestamp_ms)
        # ID transitions run first, allowing PROCESS_END-on-change followed by a
        # start edge in the same atomic input batch.
        for event in mapped_events:
            self.lifecycle._event(event)
        if self.lifecycle.lifecycle_policy is None and self.config.lifecycle.source in {"derived", "both"}:
            rule_run_id = self.lifecycle.current_product.run_id if self.lifecycle.current_product else None
            live_product_id = self.lifecycle._product_id()
            for event in self.lifecycle.rules.update(self.signals.signal_state, batch.timestamp_ms,
                                           process_active=bool(self.lifecycle.current_products) or self.lifecycle.active_run_id is not None,
                                           previous_signal_state=previous_signal_state,
                                           product_changed=bool(live_product_id and self.lifecycle.current_products
                                               and live_product_id not in {p.product_id for p in self.lifecycle.current_products})):
                # Completion evidence evaluated for the old run must not close its replacement.
                if (event.event_type in {EventType.PROCESS_END, EventType.PROCESS_ABORT}
                        and self.lifecycle.current_product and self.lifecycle.current_product.run_id != rule_run_id):
                    continue
                self.lifecycle._event(event)
        if self.lifecycle.lifecycle_policy is not None:
            self.lifecycle._python_lifecycle(batch.timestamp_ms, previous_signal_state, changed_signals)
        if self.tracking._uses_segment_reset() and not self.lifecycle.awaiting_live_confirmation:
            segment_update = next(
                (
                    update for update in accepted
                    if update.name == self.tracking._segment_signal_name() and update.quality
                ),
                None,
            )
            if (
                segment_update is not None
                and self.lifecycle.current_product is not None
                and self.lifecycle.current_product.run_id == run_id_before_batch
            ):
                self.tracking._observe_segment_signal(segment_update)
        self.checkpointing.checkpoint_if_due(batch.timestamp_ms)

    @property
    def provisional_product_id(self) -> str | None:
        return self.lifecycle.provisional_product_id

    @property
    def last_lifecycle_timestamp_ms(self) -> int | None:
        return self.lifecycle.last_lifecycle_timestamp_ms
