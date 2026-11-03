from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any, Callable, Mapping

from industrial_process_engine.config import AppConfig
from industrial_process_engine.domain import (
    CommandType, ControlCommand, EventType, ProcessContext, ProcessProduct,
    ProductContext, ProductFieldValue, ProductState, ProcessEvent, ServiceState, SignalBatch, SignalValue,
)
from industrial_process_engine.storage.sqlite import SQLiteStore
from industrial_process_engine.input.opcua_client import OpcUaClient
from industrial_process_engine.hooks import HookServices, ProcessHooks, ProcessStartPreparation
from .lifecycle_rules import LifecycleRuleEvaluator
from .product_fields import ProductField, ProductFieldEngine, ProductSummaryContext
from .models import create_model_controller

log = logging.getLogger("industrial_process_engine.processing.process_processor")

from typing import TYPE_CHECKING
from industrial_process_engine.lifecycle import LifecyclePolicy, LifecycleContext, ProcessView, ProductView, snapshot_signals

if TYPE_CHECKING:
    from .tracking_coordinator import TrackingCoordinator
    from .signal_coordinator import SignalAggregationCoordinator
    from .state_manager import ProcessorStateManager

class LifecycleCoordinator:
    tracking: TrackingCoordinator
    signals: SignalAggregationCoordinator
    checkpointing: ProcessorStateManager

    def __init__(
        self, config: AppConfig, store: SQLiteStore, signals: SignalAggregationCoordinator,
        tracking: TrackingCoordinator, *, product_fields: Mapping[str, ProductField] | None,
        run_id_factory: Callable[[int], str], opcua_client: OpcUaClient | None,
        hooks: ProcessHooks | None, lifecycle_policy: LifecyclePolicy | None, clock: Callable[[], int],
    ) -> None:
        self.config = config
        self.store = store
        self._now = clock
        self.signals = signals
        self.tracking = tracking
        if lifecycle_policy is not None and not callable(lifecycle_policy):
            raise ValueError("lifecycle_policy must be callable")
        if config.lifecycle.source == "script" and lifecycle_policy is None:
            raise ValueError("lifecycle.source: script requires a lifecycle_policy function")
        if config.lifecycle.source != "script" and lifecycle_policy is not None:
            raise ValueError("lifecycle_policy requires lifecycle.source: script")
        self.lifecycle_policy = lifecycle_policy
        self.model_controller = create_model_controller(config.process)
        self.active_run_id: str | None = None
        self.active_start_ts: int | None = None
        self.service_state = ServiceState.STARTING
        self.spatial_contexts: dict[str, tuple[ProductContext, ...]] = {}
        self.current_product: ProductContext | None = None
        self.current_products: tuple[ProductContext, ...] = ()
        self.product_fields = ProductFieldEngine(
            product_fields, config.signal_names | set(self.signals.derived_signals.derived_signals),
        )
        self.participant_ids: set[str] = set()
        self.last_lifecycle_timestamp_ms: int | None = None
        self.lifecycle_revision = 0
        self.run_id_factory = run_id_factory
        self.opcua_client = opcua_client
        self.hooks = hooks or ProcessHooks()
        self.hook_services = HookServices(opcua=opcua_client)
        self.rules = LifecycleRuleEvaluator(config.lifecycle.rules if lifecycle_policy is None else [])
        self.restart_requested = False
        self._recovery_pending = False
        self.pending_product_id: str | None = None
        self.pending_product_timestamp_ms: int | None = None
        self.provisional_run_id: str | None = None
        self.provisional_product_id: str | None = None
        self.late_binding_timeout_reported = False

    def start(self) -> None:
        durable_signals = {
            name: SignalValue(**value)
            for name, value in self.store.load_signal_state(self.config.process_id).items()
        }
        checkpoint = self.store.load_checkpoint(self.config.process_id)
        if checkpoint:
            self.checkpointing._restore(checkpoint)
            self.signals.merge_durable_signals(durable_signals)
            if self.current_product:
                changed = self.product_fields.project_inputs(
                    self.current_products, self.signals.signal_state, set(self.signals.signal_state), self._now(),
                )
                self._evaluate_product_fields(
                    self._now(), changed_fields=changed,
                    changed_signals=set(self.signals.signal_state), force=True,
                )
                self._recovery_pending = True
                self.store.log_event(
                    self._now(), self.config.process_id, "RECOVERY", "Restored active product checkpoint",
                    self.current_product.product_id, self.current_product.run_id,
                )
            else:
                self.store.log_event(
                    self._now(), self.config.process_id, "RECOVERY",
                    "Restored pending product lifecycle state", self.pending_product_id,
                )
        else:
            self.signals.merge_durable_signals(durable_signals)
        if self.signals.process_time_aggregator is not None:
            now = self._now()
            saved_time = self.store.load_process_time_checkpoint(self.config.process_id)
            if saved_time:
                self.signals.process_time_aggregator.restore(saved_time, now)
            else:
                self.signals.process_time_aggregator.start(now)
        self.service_state = ServiceState.RUNNING
        self.store.log_event(self._now(), self.config.process_id, "SERVICE_START", "Service processing started")

    def _event(self, event: ProcessEvent, snapshot: SignalBatch | None = None) -> None:
        before = (self.current_product, self.active_run_id, self._recovery_pending,
                  self.last_lifecycle_timestamp_ms)
        self._apply_event(event, snapshot)
        after = (self.current_product, self.active_run_id, self._recovery_pending,
                 self.last_lifecycle_timestamp_ms)
        if event.source != "startup" and before != after:
            self.lifecycle_revision += 1

    def _apply_event(self, event: ProcessEvent, snapshot: SignalBatch | None = None) -> None:
        if event.event_type in {
            EventType.PRODUCT_ENTER, EventType.PRODUCT_UPDATE,
            EventType.PRODUCT_EXIT, EventType.PRODUCT_ABORT,
        }:
            self._product_event(event)
            return
        if self._run_event(event):
            return
        if self.lifecycle_policy is None and event.source == "explicit" and self.config.lifecycle.source == "derived":
            return
        if self.lifecycle_policy is None and event.source == "derived" and self.config.lifecycle.source == "explicit":
            return
        if (
            self.tracking.transport is not None and self.tracking.transport.last_ts is not None
            and event.timestamp_ms < self.tracking.transport.last_ts
        ):
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, f"{event.event_type}_REJECTED",
                "Lifecycle event predates the global transport cursor", event.product_id,
            )
            return
        self.signals._advance_consumption(event.timestamp_ms, str(event.event_type))
        self.tracking._advance_spatial_drains(event.timestamp_ms)
        self.tracking._advance_spatial_to(event.timestamp_ms)
        if self.config.aggregation.mode == "time" and not self._recovery_pending:
            self.signals._advance_time(event.timestamp_ms)
        if self._recovery_pending and self.current_product:
            if event.event_type == EventType.PROCESS_END:
                product_id = self.current_product.product_id
                run_id = self.current_product.run_id
                reason = "Live process reported no active product after restart"
                self.store.fail_product(self.config.process_id, run_id, ProductState.ERROR, event.timestamp_ms, reason)
                self.store.log_event(
                    event.timestamp_ms, self.config.process_id, "PROCESS_ERROR", reason, product_id, run_id,
                )
                log.warning(
                    "Recovery ended unmatched run run_id=%s product_id=%s: %s",
                    run_id, product_id, reason,
                )
                self.tracking.discard_run(run_id)
                self.spatial_contexts.pop(run_id, None)
                self._clear_product()
                self._recovery_pending = False
                self.checkpointing.checkpoint(event.timestamp_ms)
                return
            if event.event_type == EventType.PROCESS_START:
                live_product_id = event.product_id or self._product_id()
                active_ids = {product.product_id for product in self.current_products}
                if live_product_id in active_ids:
                    self._confirm_restored_product(live_product_id, event.timestamp_ms)
                    return
                if live_product_id is None and self.config.lifecycle.product_id is None:
                    try:
                        preparation = self.hooks.before_process_start(
                            event, None, self.hook_services,
                        )
                    except Exception as error:
                        self.store.log_event(
                            event.timestamp_ms, self.config.process_id,
                            "PROCESS_START_HOOK_FAILED",
                            f"Process recovery snapshot failed: {error}"[:500],
                            None, self.current_product.run_id,
                        )
                        log.warning("Could not reconcile active process: %s", error)
                        return
                    prepared_ids = {product.product_id for product in preparation.products}
                    if prepared_ids and prepared_ids == active_ids:
                        if preparation.snapshot is not None:
                            self.signals._apply_snapshot(preparation.snapshot)
                        for product in self.current_products:
                            self.product_fields.assign(
                                product, preparation.context, event.timestamp_ms,
                            )
                        self._recovery_pending = False
                        self.tracking._reconcile(event.timestamp_ms)
                        self.store.log_event(
                            event.timestamp_ms, self.config.process_id, "RECOVERY",
                            "Live process products match checkpoint", None,
                            self.current_product.run_id,
                        )
                        log.info(
                            "Recovered active run run_id=%s products=%s",
                            self.current_product.run_id, sorted(active_ids),
                        )
                        return
                    self._recovery_pending = False
                    self._start_product(event, snapshot, preparation)
                    return
                self._recovery_pending = False
                if self.config.aggregation.mode == "time":
                    self.signals._advance_time(event.timestamp_ms, {})
        if event.event_type == EventType.PROCESS_START:
            self._start_product(event, snapshot)
        elif event.event_type == EventType.PROCESS_END:
            if snapshot is not None:
                self.signals._apply_snapshot(snapshot)
            self._end_product(event)
        elif event.event_type == EventType.PROCESS_ABORT:
            self._abort_product(event)
        else:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, str(event.event_type),
                f"{event.source} lifecycle event",
                self.current_product.product_id if self.current_product else None,
                self.current_product.run_id if self.current_product else None,
            )

    def _control(self, command: ControlCommand) -> None:
        now = self._now()
        if command.command == CommandType.PAUSE and self.service_state == ServiceState.RUNNING:
            self.signals._advance_process_time(now)
            self.checkpointing.checkpoint(now)
            self.service_state = ServiceState.PAUSED
        elif command.command == CommandType.RESUME and self.service_state == ServiceState.PAUSED:
            if self.signals.process_time_aggregator is not None:
                saved = self.store.load_process_time_checkpoint(self.config.process_id)
                if saved:
                    self.signals.process_time_aggregator.restore(saved, now)
                else:
                    self.signals.process_time_aggregator.start(now)
                self.store.save_process_time_checkpoint(
                    self.config.process_id, self.signals.process_time_aggregator.snapshot(), now,
                )
            self.service_state = ServiceState.RUNNING
        elif command.command in {CommandType.STOP, CommandType.RESTART}:
            self.signals._advance_process_time(now)
            self.signals._advance_consumption(now, "SHUTDOWN_CHECKPOINT")
            self.checkpointing.checkpoint(now)
            self.service_state = ServiceState.STOPPED
            self.restart_requested = command.command == CommandType.RESTART
        self.store.log_event(
            now, self.config.process_id, f"SERVICE_{command.command}", f"Control command {command.command}",
            self.current_product.product_id if self.current_product else None,
            self.current_product.run_id if self.current_product else None,
        )

    def _product_id(self) -> str | None:
        product_id = self.config.lifecycle.product_id
        if product_id is None:
            return None
        return self._normalized_product_id(self.signals.signal_state.get(product_id.signal))

    @staticmethod
    def _normalized_product_id(signal: SignalValue | None) -> str | None:
        if not signal or not signal.quality:
            return None
        value = str(signal.value).strip()
        return value if value and value != "0" else None

    @staticmethod
    def _merge_snapshots(first: SignalBatch | None, second: SignalBatch) -> SignalBatch:
        if first is None:
            return second
        return SignalBatch(
            updates=(*first.updates, *second.updates),
            timestamp_ms=max(first.timestamp_ms, second.timestamp_ms),
            source="process_start",
            reason="process_start",
            errors=(*first.errors, *second.errors),
        )

    def _notify_hook(self, name: str, *args: Any) -> None:
        try:
            getattr(self.hooks, name)(*args)
        except Exception as error:
            product = self.current_product
            self.store.log_event(
                self._now(), self.config.process_id, "HOOK_ERROR",
                f"{name}: {error}"[:500],
                product.product_id if product else None,
                product.run_id if product else None,
            )
            log.exception("Application hook %s failed", name)

    def _hook_process(self) -> ProcessContext:
        if not self.current_product:
            raise RuntimeError("no active process")
        return ProcessContext(
            run_id=self.current_product.run_id,
            start_ts=self.current_product.start_ts,
            products=tuple(
                ProductContext(
                    run_id=product.run_id, product_id=product.product_id,
                    start_ts=product.start_ts,
                    context={
                        name: ProductFieldValue(value.value, value.quality, value.timestamp_ms)
                        for name, value in product.context.items()
                    },
                )
                for product in self.current_products
            ),
        )

    def _product_event(self, event: ProcessEvent) -> None:
        product_id = str(event.product_id or "").strip()
        if not product_id or product_id == "0":
            self._reject_product_event(event, "A valid product_id is required")
            return
        if self.last_lifecycle_timestamp_ms is not None and event.timestamp_ms < self.last_lifecycle_timestamp_ms:
            self._reject_product_event(event, "Out-of-order lifecycle event")
            return
        if (
            self.tracking.transport is not None and self.tracking.transport.last_ts is not None
            and event.timestamp_ms < self.tracking.transport.last_ts
        ):
            self._reject_product_event(event, "Lifecycle event predates the global transport cursor")
            return
        self.signals._advance_consumption(event.timestamp_ms, str(event.event_type))
        self.tracking._advance_spatial_drains(event.timestamp_ms)
        self.tracking._advance_spatial_to(event.timestamp_ms)
        if self.config.aggregation.mode == "time" and self.current_product:
            self.signals._advance_time(event.timestamp_ms)
        if (
            self._is_current_provisional()
            and event.event_type in {EventType.PRODUCT_ENTER, EventType.PRODUCT_UPDATE}
        ):
            self._bind_current_product(product_id, event.timestamp_ms)
            if event.context:
                self._update_product(event, product_id)
            return
        if event.event_type == EventType.PRODUCT_ENTER:
            self._enter_product(event, product_id)
        elif event.event_type == EventType.PRODUCT_UPDATE:
            self._update_product(event, product_id)
        else:
            self._exit_product(event, product_id, event.event_type == EventType.PRODUCT_ABORT)

    def _enter_product(self, event: ProcessEvent, product_id: str) -> None:
        owned_run_id = self.active_run_id
        try:
            parents = self.model_controller.validate_enter(
                product_id, event.parent_product_ids, len(self.current_products),
                lambda parent: bool(
                    owned_run_id is not None
                    and self.store.product_exists(
                        self.config.process_id, owned_run_id, parent,
                    )
                ), run_active=self.active_run_id is not None,
            )
        except ValueError as error:
            self._reject_product_event(event, str(error))
            return
        if product_id in self.participant_ids:
            self._reject_product_event(event, "Product is already active or already participated in this run")
            return
        if not self.current_product and owned_run_id is not None:
            product = ProductContext(
                owned_run_id, product_id, event.timestamp_ms,
            )
            try:
                preparation = self.hooks.before_product_enter(
                    event, product_id, self.hook_services,
                )
                values = {**event.context, **dict(preparation.context)}
                self.product_fields.validate_assignments(values)
                self.product_fields.initialize(
                    product, values, self.signals.signal_state, event.timestamp_ms,
                )
                self._persist_product(
                    product, parents, event.timestamp_ms,
                )
            except Exception as error:
                self._reject_product_event(event, f"Invalid product: {error}")
                return
            self.current_product = product
            self.current_products = (product,)
            self.participant_ids.add(product_id)
            self.last_lifecycle_timestamp_ms = event.timestamp_ms
            self.signals.aggregator.start(product.run_id, product_id, event.timestamp_ms)
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PRODUCT_ENTER",
                "Product entered processing", product_id, product.run_id,
            )
            log.info("Product entered run_id=%s product_id=%s", product.run_id, product_id)
            self._notify_hook("after_product_enter", product)
            self.checkpointing.checkpoint(event.timestamp_ms)
            return
        if not self.current_product:
            try:
                preparation = self.hooks.before_product_enter(event, product_id, self.hook_services)
            except Exception as error:
                self._reject_product_event(event, f"Product enter preparation failed: {error}")
                return
            self._start_product(event, preparation=preparation)
            product = next((p for p in self.current_products if p.product_id == product_id), None)
            if product is not None:
                log.info("Product entered run_id=%s product_id=%s", product.run_id, product_id)
                self._notify_hook("after_product_enter", product)
            return
        if self.tracking.spatial_enabled:
            self._reject_product_event(
                event, "A spatial origin already contains an active product; exit it before the next entry",
            )
            return
        cut = self.signals.aggregator.cut(event.timestamp_ms)
        if cut:
            self.signals._persist_windows([cut])
        try:
            preparation = self.hooks.before_product_enter(event, product_id, self.hook_services)
            values = {**event.context, **dict(preparation.context)}
            self.product_fields.validate_assignments(values)
            product = ProductContext(self.current_product.run_id, product_id, event.timestamp_ms)
            self.product_fields.initialize(product, values, self.signals.signal_state, event.timestamp_ms)
            self._persist_product(
                product, parents, event.timestamp_ms,
            )
        except Exception as error:
            self._reject_product_event(event, f"Invalid product fields: {error}")
            return
        self.current_products = (*self.current_products, product)
        self.participant_ids.add(product_id)
        self.last_lifecycle_timestamp_ms = event.timestamp_ms
        self.signals._advance_consumption(event.timestamp_ms, "PRODUCT_ENTER")
        self.checkpointing.checkpoint(event.timestamp_ms)
        self.store.log_event(event.timestamp_ms, self.config.process_id, "PRODUCT_ENTER",
                             "Product entered processing", product_id, product.run_id)
        log.info("Product entered run_id=%s product_id=%s", product.run_id, product_id)
        self._notify_hook("after_product_enter", product)

    def _update_product(self, event: ProcessEvent, product_id: str) -> None:
        product = next((p for p in self.current_products if p.product_id == product_id), None)
        if product is None:
            self._reject_product_event(event, "Unknown or inactive product")
            return
        try:
            prepared = self.hooks.before_product_update(event, product, self.hook_services)
            changed = self.product_fields.assign(
                product, {**event.context, **dict(prepared)}, event.timestamp_ms,
            )
        except Exception as error:
            self._reject_product_event(event, f"Invalid product fields: {error}")
            return
        self.last_lifecycle_timestamp_ms = event.timestamp_ms
        self._evaluate_product_fields(event.timestamp_ms, changed_fields=changed)
        self.signals._advance_consumption(event.timestamp_ms, "PRODUCT_UPDATE")
        self.checkpointing.checkpoint(event.timestamp_ms)
        self.store.log_event(event.timestamp_ms, self.config.process_id, "PRODUCT_UPDATE",
                             f"Updated fields: {sorted(changed)}", product_id, product.run_id)
        log.info(
            "Product updated run_id=%s product_id=%s fields=%s",
            product.run_id, product_id, sorted(changed),
        )
        self._notify_hook("after_product_update", product, frozenset(changed))

    def _exit_product(self, event: ProcessEvent, product_id: str, aborted: bool) -> None:
        product = next((p for p in self.current_products if p.product_id == product_id), None)
        if product is None:
            if aborted and self.tracking.spatial_aggregator is not None:
                draining = next((
                    item for item in self.tracking.spatial_aggregator.products.values()
                    if item.product_id == product_id and item.exit_coordinate_m is not None
                ), None)
                if draining is not None:
                    for record in self.tracking.spatial_aggregator.finalize(draining.run_id):
                        self.store.persist_window(record)
                    self.store.abort_draining_process(
                        self.config.process_id, draining.run_id, event.timestamp_ms,
                        "Lifecycle abort during downstream drain",
                    )
                    self.product_fields.clear_run(draining.run_id)
                    self.tracking.spatial_aggregator.remove(draining.run_id)
                    self.spatial_contexts.pop(draining.run_id, None)
                    self.store.log_event(
                        event.timestamp_ms, self.config.process_id, "PRODUCT_ABORT",
                        "Draining product aborted", product_id, draining.run_id,
                    )
                    self.checkpointing.checkpoint(event.timestamp_ms)
                    return
            self._reject_product_event(event, "Unknown or inactive product")
            return
        if self.tracking.spatial_enabled:
            if aborted:
                self._abort_product(ProcessEvent(
                    EventType.PROCESS_ABORT, event.timestamp_ms, product_id,
                    event.context, event.source,
                ))
                return
            try:
                preparation = self.hooks.before_product_exit(event, product, self.hook_services)
                self.product_fields.assign(product, preparation.context, event.timestamp_ms)
            except Exception as error:
                self.store.log_event(
                    event.timestamp_ms, self.config.process_id, "PRODUCT_EXIT_HOOK_FAILED",
                    str(error)[:500], product_id, product.run_id,
                )
            self._begin_spatial_drain(event.timestamp_ms, "PRODUCT_EXIT")
            log.info("Product exited origin run_id=%s product_id=%s", product.run_id, product_id)
            self._notify_hook("after_product_exit", product, event.timestamp_ms, str(event.event_type))
            return
        cut = self.signals.aggregator.cut(event.timestamp_ms)
        if cut:
            self.signals._persist_windows([cut])
        try:
            preparation = self.hooks.before_product_exit(event, product, self.hook_services)
            self.product_fields.assign(product, preparation.context, event.timestamp_ms)
        except Exception as error:
            self.store.log_event(event.timestamp_ms, self.config.process_id, "PRODUCT_EXIT_HOOK_FAILED",
                                 str(error)[:500], product_id, product.run_id)
        self.signals._advance_consumption(event.timestamp_ms, "PRODUCT_ABORT" if aborted else "PRODUCT_EXIT")
        windows = tuple(self.store.windows_for_product(self.config.process_id, product.run_id, product_id))
        summary, errors = self.product_fields.calculate_summary(ProductSummaryContext(
            product=product, end_ts=event.timestamp_ms, windows=windows, products=self.current_products,
        ))
        state = ProductState.ABORTED if aborted else ProductState.COMPLETE
        self.store.finalize_product(self.config.process_id, product.run_id, product_id, event.timestamp_ms,
                                    summary, state, "Lifecycle abort" if aborted else None)
        for error in errors:
            self.store.log_event(event.timestamp_ms, self.config.process_id, "PRODUCT_SUMMARY_ERROR",
                                 error[:500], product_id, product.run_id)
        remaining = tuple(p for p in self.current_products if p.product_id != product_id)
        self.current_products = remaining
        self.current_product = remaining[0] if remaining else None
        self.last_lifecycle_timestamp_ms = event.timestamp_ms
        self.store.log_event(event.timestamp_ms, self.config.process_id, str(event.event_type),
                             "Product left processing", product_id, product.run_id)
        log.info(
            "Product %s run_id=%s product_id=%s",
            "aborted" if aborted else "exited", product.run_id, product_id,
        )
        self._notify_hook("after_product_exit", product, event.timestamp_ms, str(event.event_type))
        if remaining:
            self.signals._advance_consumption(event.timestamp_ms, "MEMBERSHIP_CHANGED")
            self.checkpointing.checkpoint(event.timestamp_ms)
            return
        if not self.model_controller.close_on_last_product_exit:
            self.current_product = None
            self.current_products = ()
            self.signals.aggregator.run_id = None
            self.signals.aggregator.product_id = None
            self.signals.aggregator.segment_active = False
            self.checkpointing.checkpoint(event.timestamp_ms)
            return
        for participant_id in self.participant_ids:
            self.store.update_product_summary_values(
                self.config.process_id, product.run_id, participant_id,
                self.signals.consumption.summary_values(participant_id),
            )
        self.store.complete_run(self.config.process_id, product.run_id, event.timestamp_ms)
        self.product_fields.clear_run(product.run_id)
        self._clear_product()
        self.checkpointing.checkpoint(event.timestamp_ms)

    def _reject_product_event(self, event: ProcessEvent, message: str) -> None:
        self.store.log_event(event.timestamp_ms, self.config.process_id,
                             f"{event.event_type}_REJECTED", message[:500], event.product_id,
                             self.current_product.run_id if self.current_product else None)
        log.warning("Rejected %s for %s: %s", event.event_type, event.product_id, message)

    def _start_product(
        self, event: ProcessEvent, snapshot: SignalBatch | None = None,
        preparation: ProcessStartPreparation | None = None,
    ) -> None:
        late_binding = self._late_binding_config()
        proposed_product_id = event.product_id or self.pending_product_id
        provisional_product_id: str | None = None
        if proposed_product_id is None and late_binding is not None:
            provisional_product_id = (
                f"{late_binding.placeholder_prefix.strip()}-{event.timestamp_ms}"
            )
            proposed_product_id = provisional_product_id
        elif proposed_product_id is None:
            proposed_product_id = self._product_id()
        if preparation is None:
            try:
                preparation = self.hooks.before_process_start(
                    event, proposed_product_id, self.hook_services,
                )
            except Exception as error:
                message = f"Process start preparation failed: {error}"
                self.store.log_event(
                    event.timestamp_ms, self.config.process_id, "PROCESS_START_HOOK_FAILED",
                    message[:500], event.product_id,
                )
                log.warning("Rejected process start: %s", message)
                return
        if preparation.snapshot is not None:
            snapshot = self._merge_snapshots(snapshot, preparation.snapshot)
        if snapshot is not None:
            required_failures = [
                update.name for update in snapshot.updates
                if not update.quality
                and self.config.mapping_by_name.get(update.name) is not None
                and self.config.mapping_by_name[update.name].required
            ]
            if required_failures:
                self.store.log_event(
                    event.timestamp_ms, self.config.process_id, "PROCESS_START_SNAPSHOT_FAILED",
                    f"Required OPC UA values unavailable: {required_failures}", event.product_id,
                )
                log.warning(
                    "Rejected process start: required OPC UA values unavailable: %s", required_failures,
                )
                return
        configured_products = preparation.products
        if not configured_products:
            configured_products = (
                (ProcessProduct(proposed_product_id),) if proposed_product_id else ()
            )
        product_ids = [str(product.product_id).strip() for product in configured_products]
        if not product_ids or any(not value or value == "0" for value in product_ids):
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                "No valid products were supplied",
            )
            log.warning("Rejected process start: no valid products were supplied")
            return
        if len(product_ids) != len(set(product_ids)):
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                "Duplicate product IDs were supplied",
            )
            log.warning("Rejected process start: duplicate product IDs were supplied")
            return
        if self.tracking.spatial_enabled and len(product_ids) != 1:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                "Spatial origin tracking requires one product per run", product_ids[0],
            )
            log.warning("Rejected spatial process start with multiple products: %s", product_ids)
            return
        try:
            self.product_fields.validate_assignments(preparation.context)
            for product in configured_products:
                self.product_fields.validate_assignments(product.context)
        except (TypeError, ValueError, ArithmeticError) as error:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                f"Invalid product fields: {error}"[:500], product_ids[0],
            )
            log.warning("Rejected process start: invalid product fields: %s", error)
            return
        initial_segment_no = self.tracking._configured_segment_no(for_start=True)
        if self.tracking._uses_segment_reset() and initial_segment_no is None:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                "No valid positive segment number is available", product_ids[0],
            )
            log.warning(
                "Rejected process start: no valid positive segment number is available",
            )
            return
        had_current = self.current_product is not None
        boundary_rebased = bool(
            had_current and self.tracking._uses_segment_reset()
            and self.tracking.last_direct_reset_timestamp_ms is not None
            and (
                self.tracking.pending_segment_reset_timestamp_ms is not None
                or self.signals.aggregator.axis_position <= 1e-12
            )
        )
        if self.current_product:
            old_run_id = self.current_product.run_id
            try:
                self._complete_current(event.timestamp_ms, "PROCESS_ROLLOVER")
            except Exception:
                self.service_state = ServiceState.ERROR
                raise
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_ROLLOVER",
                f"Completed process before starting products {product_ids}", None, old_run_id,
            )
            log.info(
                "Process rollover completed old run_id=%s; next products=%s",
                old_run_id, product_ids,
            )
        if snapshot is not None:
            self.signals._apply_snapshot(snapshot)
        run_id = self.run_id_factory(event.timestamp_ms)
        common_context = dict(event.context)
        common_context.update(preparation.context)
        contexts_list: list[ProductContext] = []
        try:
            for product_id, product in zip(product_ids, configured_products, strict=True):
                context = ProductContext(
                    run_id=run_id, product_id=product_id, start_ts=event.timestamp_ms,
                )
                self.product_fields.initialize(
                    context, {**common_context, **dict(product.context)},
                    self.signals.signal_state, event.timestamp_ms,
                )
                contexts_list.append(context)
        except (TypeError, ValueError, ArithmeticError) as error:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                f"Invalid product fields: {error}"[:500], product_ids[0],
            )
            log.warning("Rejected process start: invalid product fields: %s", error)
            return
        contexts = tuple(contexts_list)
        try:
            self.store.start_products(
                self.config.process_id, contexts,
                sync_blocked=bool(
                    provisional_product_id is not None
                    and len(contexts) == 1
                    and contexts[0].product_id == provisional_product_id
                ),
                start_mode=(
                    "startup_partial" if event.source == "startup" else "normal"
                ),
            )
        except Exception:
            self.service_state = ServiceState.ERROR
            raise
        self.current_products = contexts
        self.current_product = contexts[0]
        if (
            provisional_product_id is not None
            and len(contexts) == 1
            and contexts[0].product_id == provisional_product_id
        ):
            self.provisional_run_id = run_id
            self.provisional_product_id = provisional_product_id
            self.late_binding_timeout_reported = False
        else:
            self.provisional_run_id = None
            self.provisional_product_id = None
            self.late_binding_timeout_reported = False
        if self.tracking.spatial_enabled:
            self.spatial_contexts[run_id] = contexts
        self.participant_ids = set(product_ids)
        self.last_lifecycle_timestamp_ms = event.timestamp_ms
        self.pending_product_id = None
        self.pending_product_timestamp_ms = None
        self.tracking.start_product(event, initial_segment_no, boundary_rebased, had_current, product_ids, run_id)
        self._evaluate_product_fields(event.timestamp_ms, force=True)
        self.signals._advance_consumption(event.timestamp_ms, "PRODUCT_ENTER")
        self.store.log_event(
            event.timestamp_ms, self.config.process_id, "PROCESS_START",
            f"Process started from {event.source} with {len(contexts)} product(s)", None, run_id,
        )
        self.checkpointing.checkpoint(event.timestamp_ms)
        log.info(
            "Started processing run run_id=%s products=%s source=%s",
            run_id, product_ids, event.source,
        )
        self._notify_hook("after_process_start", self._hook_process())

    def _end_product(self, event: ProcessEvent) -> None:
        if not self.current_product:
            self.store.log_event(event.timestamp_ms, self.config.process_id, "PROCESS_END_IGNORED", "No active process")
            log.info("Ignored process end: no processing run is active")
            return
        active_ids = {product.product_id for product in self.current_products}
        if event.product_id and event.product_id not in active_ids:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_END_REJECTED",
                f"Product mismatch: {event.product_id}", None, self.current_product.run_id,
            )
            log.warning(
                "Rejected process end for product_id=%s; active run_id=%s products=%s",
                event.product_id, self.current_product.run_id, sorted(active_ids),
            )
            return
        run_id = self.current_product.run_id
        self._complete_current(event.timestamp_ms, "PROCESS_END")
        self.store.log_event(
            event.timestamp_ms, self.config.process_id, "PROCESS_END", "Process completed", None, run_id,
        )

    def _complete_current(self, timestamp_ms: int, reason: str) -> None:
        assert self.current_product is not None
        if self.tracking.spatial_enabled:
            self._begin_spatial_drain(timestamp_ms, reason)
            return
        products = self.current_products
        run_id = self.current_product.run_id
        start_ts = self.current_product.start_ts
        self._prepare_process_end(timestamp_ms, reason)
        self._evaluate_product_fields(timestamp_ms, force=True)
        partial = self.signals.aggregator.finalize_partial(timestamp_ms)
        partials = self.signals._windows_for_products(partial) if partial else ()
        summaries: dict[str, dict[str, Any | None]] = {}
        summary_errors: list[tuple[str, str]] = []
        for product in products:
            existing = self.store.windows_for_product(
                self.config.process_id, run_id, product.product_id,
            )
            product_partial = next(
                (record for record in partials if record.product_id == product.product_id), None,
            )
            windows = tuple([*existing, *([self.signals._window_mapping(product_partial)] if product_partial else [])])
            values, errors = self.product_fields.calculate_summary(ProductSummaryContext(
                product=product, end_ts=timestamp_ms, windows=windows, products=products,
            ))
            summaries[product.product_id] = values
            summary_errors.extend((product.product_id, error) for error in errors)
        self.store.complete_process(
            self.config.process_id, run_id, timestamp_ms, partials, summaries,
        )
        if self.tracking._uses_segment_reset() and self.signals.aggregator.segment_active:
            self.signals.aggregator.pause_segment(timestamp_ms)
            if self.tracking.position is not None:
                self.tracking.position.pause_segment()
            self.tracking._notify_segment_end(timestamp_ms, reason)
        for product_id, error in summary_errors:
            self.store.log_event(
                timestamp_ms, self.config.process_id, "PRODUCT_SUMMARY_ERROR", error[:500], product_id, run_id,
            )
        log.info(
            "Completed processing run run_id=%s products=%s reason=%s duration_s=%.3f",
            run_id, [product.product_id for product in products], reason,
            (timestamp_ms - start_ts) / 1000.0,
        )
        self._notify_hook(
            "after_process_end", self._hook_process(), timestamp_ms, reason,
        )
        self._clear_product()

    def _prepare_process_end(self, timestamp_ms: int, reason: str) -> None:
        assert self.current_product is not None
        event = ProcessEvent(
            EventType.PROCESS_END, timestamp_ms, source=reason.lower(),
        )
        try:
            preparation = self.hooks.before_process_end(
                event, self._hook_process(), self.hook_services,
            )
            if preparation.snapshot is not None:
                self.signals._apply_snapshot(preparation.snapshot)
            for product in self.current_products:
                self.product_fields.assign(product, preparation.context, timestamp_ms)
        except Exception as error:
            message = f"Process end preparation failed: {error}"
            self.store.log_event(
                timestamp_ms, self.config.process_id, "PROCESS_END_HOOK_FAILED",
                message[:500], self.current_product.product_id,
                self.current_product.run_id,
            )
            log.warning(
                "Continuing product completion run_id=%s product_id=%s: %s",
                self.current_product.run_id, self.current_product.product_id, message,
            )

    def _abort_product(self, event: ProcessEvent) -> None:
        if not self.current_product:
            return
        run_id = self.current_product.run_id
        if self.tracking.spatial_enabled and self.tracking.spatial_aggregator is not None:
            product = self.tracking.spatial_aggregator.products.get(run_id)
            if product is not None and product.end_ts is None:
                product.end_ts = event.timestamp_ms
                product.material_length_m = max(
                    0.0, (self.tracking.transport.position_m if self.tracking.transport else 0.0)
                    - product.entry_coordinate_m,
                )
            for record in self.tracking.spatial_aggregator.finalize(run_id):
                self.store.persist_window(record)
        self.store.fail_process(
            self.config.process_id, run_id, ProductState.ABORTED, event.timestamp_ms, "Lifecycle abort",
        )
        self.store.log_event(
            event.timestamp_ms, self.config.process_id, "PROCESS_ABORT", "Process aborted", None, run_id,
        )
        log.warning("Aborted processing run run_id=%s", run_id)
        if self.tracking.spatial_enabled and self.tracking.spatial_aggregator is not None:
            if run_id in self.tracking.spatial_aggregator.products:
                self.tracking.spatial_aggregator.remove(run_id)
            self.spatial_contexts.pop(run_id, None)
        self._clear_product()
        self.checkpointing.checkpoint(event.timestamp_ms)

    def _clear_product(self) -> None:
        if self.current_product is not None:
            self.product_fields.clear_run(self.current_product.run_id)
        self.current_product = None
        self.current_products = ()
        self.provisional_run_id = None
        self.provisional_product_id = None
        self.late_binding_timeout_reported = False
        self.participant_ids.clear()
        self.last_lifecycle_timestamp_ms = None
        self.tracking.clear_product()
        self.signals.clear_product()

    def _late_binding_config(self) -> Any | None:
        product_id = self.config.lifecycle.product_id
        if product_id is None or not product_id.late_binding.enabled:
            return None
        return product_id.late_binding

    def _uses_late_binding(self) -> bool:
        return self._late_binding_config() is not None

    def _is_current_provisional(self) -> bool:
        return bool(
            self.current_product is not None
            and self.provisional_run_id == self.current_product.run_id
            and self.provisional_product_id == self.current_product.product_id
        )

    def _start_pending_after_reset(self) -> None:
        if (
            self.current_product is not None
            or not self.pending_product_id
            or self.pending_product_timestamp_ms is None
            or self.tracking.position_reset_timestamp_ms is None
        ):
            return
        product_id = self.pending_product_id
        start_timestamp_ms = max(
            self.pending_product_timestamp_ms, self.tracking.position_reset_timestamp_ms,
        )
        self._start_product(ProcessEvent(
            EventType.PROCESS_START, start_timestamp_ms, product_id, source="position_reset",
        ))

    def _bind_current_product(self, product_id: str, timestamp_ms: int) -> None:
        if not self._is_current_provisional() or self.current_product is None:
            return
        run_id = self.current_product.run_id
        old_product_id = self.current_product.product_id
        self.store.bind_product_id(
            self.config.process_id, run_id, old_product_id, product_id,
        )
        self.product_fields.bind_product_id(run_id, old_product_id, product_id)
        self.signals.consumption.bind_product_id(old_product_id, product_id)
        for product in self.current_products:
            if product.product_id == old_product_id:
                product.product_id = product_id
        self.current_product = self.current_products[0]
        self.participant_ids.discard(old_product_id)
        self.participant_ids.add(product_id)
        if self.signals.aggregator.run_id == run_id:
            self.signals.aggregator.product_id = product_id
        if self.tracking.spatial_aggregator is not None and run_id in self.tracking.spatial_aggregator.products:
            self.tracking.spatial_aggregator.bind_product_id(run_id, product_id)
        self.provisional_run_id = None
        self.provisional_product_id = None
        self.late_binding_timeout_reported = False
        self._recovery_pending = False
        self.pending_product_id = None
        self.pending_product_timestamp_ms = None
        self.store.log_event(
            timestamp_ms, self.config.process_id, "PRODUCT_ID_BOUND",
            f"Bound provisional product {old_product_id} to {product_id}", product_id, run_id,
        )
        self.checkpointing.checkpoint(timestamp_ms)
        log.info(
            "Bound provisional product run_id=%s old_product_id=%s product_id=%s",
            run_id, old_product_id, product_id,
        )

    def _bind_unresolved_run(self, product_id: str, timestamp_ms: int) -> bool:
        if not self._uses_late_binding():
            return False
        unresolved = self.store.unresolved_runs(self.config.process_id)
        if not unresolved:
            return False
        if len(unresolved) != 1:
            self.store.log_event(
                timestamp_ms, self.config.process_id, "PRODUCT_ID_BIND_REJECTED",
                f"Cannot choose among {len(unresolved)} unresolved runs", product_id,
            )
            return True
        run_id = unresolved[0]["run_id"]
        products = self.store.products_for_run(self.config.process_id, run_id)
        if len(products) != 1:
            self.store.log_event(
                timestamp_ms, self.config.process_id, "PRODUCT_ID_BIND_REJECTED",
                "Late binding requires exactly one provisional product", product_id, run_id,
            )
            return True
        old_product_id = products[0]["product_id"]
        self.store.bind_product_id(
            self.config.process_id, run_id, old_product_id, product_id,
        )
        self.store.log_event(
            timestamp_ms, self.config.process_id, "PRODUCT_ID_BOUND",
            f"Bound completed provisional product {old_product_id} to {product_id}",
            product_id, run_id,
        )
        log.info(
            "Bound completed provisional product run_id=%s old_product_id=%s product_id=%s",
            run_id, old_product_id, product_id,
        )
        return True

    def _check_late_binding_timeout(self, timestamp_ms: int) -> None:
        late_binding = self._late_binding_config()
        if (
            late_binding is None or late_binding.timeout_s is None
            or self.current_product is None or not self._is_current_provisional()
            or self.late_binding_timeout_reported
            or timestamp_ms < self.current_product.start_ts + int(late_binding.timeout_s * 1000)
        ):
            return
        self.late_binding_timeout_reported = True
        self.store.log_event(
            timestamp_ms, self.config.process_id, "PRODUCT_ID_BIND_TIMEOUT",
            "Provisional run is still waiting for a product ID",
            self.current_product.product_id, self.current_product.run_id,
        )
        self.checkpointing.checkpoint(timestamp_ms)

    def _evaluate_product_fields(
        self, timestamp_ms: int, *, changed_fields: set[str] | None = None,
        changed_signals: set[str] | None = None, force: bool = False,
    ) -> None:
        if not self.current_product:
            return
        position_m = self.tracking.position.position_m if self.tracking.position is not None else None
        if self.tracking.transport is not None and self.tracking.spatial_aggregator is not None:
            spatial_product = self.tracking.spatial_aggregator.products.get(self.current_product.run_id)
            if spatial_product is not None:
                position_m = max(
                    0.0, self.tracking.transport.position_m - spatial_product.entry_coordinate_m,
                )
        errors = self.product_fields.evaluate(
            self.current_products, self.signals.signal_state, timestamp_ms,
            position_m,
            changed_fields=changed_fields, changed_signals=changed_signals, force=force,
        )
        for product_id, error in errors:
            self.store.log_event(
                timestamp_ms, self.config.process_id, "PRODUCT_FIELD_CALCULATION_ERROR",
                error[:500], product_id, self.current_product.run_id,
            )

    def set_service_state(self, state: ServiceState) -> None:
        self.service_state = state

    def _run_event(self, event: ProcessEvent) -> bool:
        if not self.model_controller.explicit_run_boundaries:
            return False
        if event.event_type == EventType.PROCESS_START:
            self._start_run(event)
        elif event.event_type in {EventType.PROCESS_END, EventType.PROCESS_ABORT}:
            self._end_run(event)
        else:
            return False
        return True

    def _start_run(self, event: ProcessEvent) -> None:
        active_run = self.active_run_id
        if active_run is not None:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                "A process run is already active", None, active_run,
            )
            return
        run_id = self.run_id_factory(event.timestamp_ms)
        try:
            self.store.start_run(self.config.process_id, run_id, event.timestamp_ms)
        except Exception as error:
            self.store.log_event(
                event.timestamp_ms, self.config.process_id, "PROCESS_START_REJECTED",
                str(error)[:500], None, run_id,
            )
            return
        self.active_run_id = run_id
        self.active_start_ts = event.timestamp_ms
        self.participant_ids.clear()
        self.store.log_event(event.timestamp_ms, self.config.process_id, "PROCESS_START",
                             "Process run started", None, run_id)
        self.checkpointing.checkpoint(event.timestamp_ms)

    def _end_run(self, event: ProcessEvent) -> None:
        run_id = self.active_run_id
        if run_id is None:
            self.store.log_event(event.timestamp_ms, self.config.process_id, "PROCESS_END_IGNORED",
                                 "No process run is active")
            return
        aborted = event.event_type == EventType.PROCESS_ABORT
        for product in tuple(self.current_products):
            self._exit_product(ProcessEvent(
                EventType.PRODUCT_ABORT if aborted else EventType.PRODUCT_EXIT,
                event.timestamp_ms, product.product_id, source=event.source,
            ), product.product_id, aborted)
        if aborted:
            self.store.fail_process(self.config.process_id, run_id, ProductState.ABORTED,
                                    event.timestamp_ms, "Process aborted")
        else:
            self.store.complete_run(self.config.process_id, run_id, event.timestamp_ms)
        self.product_fields.clear_run(run_id)
        self.active_run_id = None
        self.active_start_ts = None
        self.participant_ids.clear()
        self.store.delete_checkpoint(self.config.process_id)
        self.store.log_event(event.timestamp_ms, self.config.process_id, str(event.event_type),
                             "Process run ended", None, run_id)

    def reset(self) -> None:
        self.spatial_contexts.clear()
        self.model_controller = create_model_controller(self.config.process)
        self.rules = LifecycleRuleEvaluator(self.config.lifecycle.rules if self.lifecycle_policy is None else [])
        self._recovery_pending = False
        self.pending_product_id = None
        self.pending_product_timestamp_ms = None
        self.provisional_run_id = None
        self.provisional_product_id = None
        self.late_binding_timeout_reported = False

    def restore(self, payload: dict[str, Any]) -> None:
        lifecycle = payload.get("lifecycle", {})
        has_active_product = "products" in payload
        self.participant_ids = set(lifecycle.get("participant_ids", []))
        self.last_lifecycle_timestamp_ms = lifecycle.get("last_lifecycle_timestamp_ms")
        self.pending_product_id = lifecycle.get("pending_product_id")
        self.pending_product_timestamp_ms = lifecycle.get("pending_product_timestamp_ms")
        self.provisional_run_id = lifecycle.get("provisional_run_id")
        self.provisional_product_id = lifecycle.get("provisional_product_id")
        self.late_binding_timeout_reported = bool(
            lifecycle.get("late_binding_timeout_reported", False)
        )
        self.active_run_id = payload.get("model", {}).get("run_id")
        self.active_start_ts = payload.get("model", {}).get("start_ts")
        self.spatial_contexts = {
            run_id: tuple(
                ProductContext(
                    run_id=item["run_id"], product_id=item["product_id"],
                    start_ts=int(item["start_ts"]),
                    context=self.product_fields.restore_context(
                        item.get("context", {}), int(payload["updated_at"]),
                    ),
                ) for item in items
            ) for run_id, items in payload.get("spatial_contexts", {}).items()
        }
        if not has_active_product:
            return
        self.current_products = tuple(
            ProductContext(
                run_id=value["run_id"], product_id=value["product_id"],
                start_ts=value["start_ts"],
                context=self.product_fields.restore_context(
                    value.get("context", {}), int(payload["updated_at"]),
                ),
            )
            for value in payload["products"]
        )
        self.current_product = self.current_products[0]
        if self.tracking.spatial_enabled:
            self.spatial_contexts[self.current_product.run_id] = self.current_products

    def checkpoint_flags(self) -> dict[str, Any]:
        return {
                "participant_ids": sorted(self.participant_ids),
                "last_lifecycle_timestamp_ms": self.last_lifecycle_timestamp_ms,
                "pending_product_id": self.pending_product_id,
                "pending_product_timestamp_ms": self.pending_product_timestamp_ms,
                "provisional_run_id": self.provisional_run_id,
                "provisional_product_id": self.provisional_product_id,
                "late_binding_timeout_reported": self.late_binding_timeout_reported,
        }

    def snapshot(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"model": ({"run_id": self.active_run_id, "start_ts": self.active_start_ts}
                                                   if self.config.process.model != "continuous" else {})}
        if self.tracking.spatial_enabled:
            payload["spatial_contexts"] = {
                run_id: [
                    {
                        "run_id": product.run_id, "product_id": product.product_id,
                        "start_ts": product.start_ts,
                        "context": self.product_fields.checkpoint_context(product),
                    } for product in products
                ] for run_id, products in self.spatial_contexts.items()
            }
        if self.current_product:
            payload.update({
                "products": [
                    {
                        "run_id": product.run_id,
                        "product_id": product.product_id,
                        "start_ts": product.start_ts,
                        "context": self.product_fields.checkpoint_context(product),
                    }
                    for product in self.current_products
                ],
            })
        return payload

    def release_origin(self) -> None:
        self.current_product = None
        self.current_products = ()
        self.participant_ids.clear()
        self.last_lifecycle_timestamp_ms = None

    def set_pending_product(self, product_id: str | None, timestamp_ms: int | None) -> None:
        self.pending_product_id = product_id
        self.pending_product_timestamp_ms = timestamp_ms

    def set_hooks(self, hooks: ProcessHooks) -> None:
        self.hooks = hooks

    def _script_lifecycle(
        self, timestamp_ms: int, previous: Mapping[str, SignalValue], changed: set[str],
    ) -> None:
        process = None
        run_id = self.current_product.run_id if self.current_product else self.active_run_id
        if run_id is not None:
            process = ProcessView(
                run_id, self.active_start_ts if self.active_start_ts is not None else self.current_product.start_ts,
                tuple(ProductView(p.run_id, p.product_id, p.start_ts, snapshot_signals(p.context))
                      for p in self.current_products),
            )
        context = LifecycleContext(
            timestamp_ms,
            snapshot_signals(self.signals.signal_state, timestamp_ms, self.config.process.stale_after_ms,
                             self.signals.derived_signals.stale_overrides, self.config.process.clock_skew_tolerance_ms),
            snapshot_signals(previous, timestamp_ms, self.config.process.stale_after_ms,
                             self.signals.derived_signals.stale_overrides, self.config.process.clock_skew_tolerance_ms),
            frozenset(changed), process,
        )
        assert self.lifecycle_policy is not None
        events = self.lifecycle_policy(context)
        if not isinstance(events, tuple) or any(
            not isinstance(event, ProcessEvent) or not isinstance(event.event_type, EventType)
            or event.timestamp_ms != timestamp_ms for event in events
        ):
            raise ValueError("lifecycle_policy must return a tuple of ProcessEvents at context.timestamp_ms")
        # Recovery is an engine responsibility; scripts need only production rules.
        binding = self.config.lifecycle.product_id
        if self._recovery_pending and binding is not None and binding.signal in changed:
            live = context.signals.get(binding.signal)
            product_id = self._normalized_product_id(live)
            if product_id is not None and any(p.product_id == product_id for p in self.current_products):
                self._confirm_restored_product(product_id, timestamp_ms)
                self.lifecycle_revision += 1
        for event in events:
            current_run = self.current_product.run_id if self.current_product else self.active_run_id
            if event.event_type in {EventType.PROCESS_END, EventType.PROCESS_ABORT} and current_run != run_id:
                continue
            if event.event_type in {EventType.PRODUCT_EXIT, EventType.PRODUCT_ABORT}:
                if current_run != run_id:
                    continue
            self._event(replace(event, source="script"))

    def _begin_spatial_drain(self, timestamp_ms: int, reason: str) -> None:
        assert self.current_product is not None
        assert self.tracking.spatial_aggregator is not None and self.tracking.transport is not None
        run_id = self.current_product.run_id
        self._prepare_process_end(timestamp_ms, reason)
        self._evaluate_product_fields(timestamp_ms, force=True)
        material_length = self.tracking.spatial_aggregator.origin_exit(
            run_id, timestamp_ms, self.tracking.transport.position_m,
        )
        self.store.mark_process_draining(
            self.config.process_id, run_id, timestamp_ms, material_length,
        )
        self.store.log_event(
            timestamp_ms, self.config.process_id, "PROCESS_DRAINING",
            f"Position handoff recorded; {self.tracking.spatial_aggregator.line_length_m:.3f} m of line travel remaining",
            None, run_id,
        )
        log.info("Process draining run_id=%s reason=%s", run_id, reason)
        self.release_origin()
        if self.tracking.spatial_aggregator.is_drained(run_id, self.tracking.transport.position_m):
            for record in self.tracking.spatial_aggregator.finalize(run_id):
                self.store.persist_window(record)
            self._finish_spatial_run(run_id, timestamp_ms)
        self.checkpointing.checkpoint(timestamp_ms)

    def _finish_spatial_run(self, run_id: str, drained_ts: int) -> None:
        assert self.tracking.spatial_aggregator is not None
        product_state = self.tracking.spatial_aggregator.products.get(run_id)
        if product_state is None:
            return
        products = self.spatial_contexts.get(run_id, ())
        summaries: dict[str, dict[str, Any | None]] = {}
        for product in products:
            windows = tuple(self.store.windows_for_product(
                self.config.process_id, run_id, product.product_id,
            ))
            values, errors = self.product_fields.calculate_summary(ProductSummaryContext(
                product=product, end_ts=product_state.end_ts or drained_ts,
                windows=windows, products=products,
            ))
            summaries[product.product_id] = values
            for error in errors:
                self.store.log_event(
                    drained_ts, self.config.process_id, "PRODUCT_SUMMARY_ERROR", error[:500],
                    product.product_id, run_id,
                )
        self.store.complete_draining_process(self.config.process_id, run_id, drained_ts, summaries)
        self.store.log_event(
            drained_ts, self.config.process_id, "PROCESS_DRAINED",
            "The product reached the configured tracked-line end", None, run_id,
        )
        log.info("Completed draining process run_id=%s", run_id)
        self.product_fields.clear_run(run_id)
        self.tracking.spatial_aggregator.remove(run_id)
        self.spatial_contexts.pop(run_id, None)

    def _persist_product(
        self, product: ProductContext, parents: tuple[str, ...], timestamp_ms: int,
    ) -> None:
        if self.model_controller.genealogy:
            self.store.start_product_with_relations(self.config.process_id, product, parents, timestamp_ms)
        else:
            self.store.start_product(self.config.process_id, product)

    def _confirm_restored_product(self, product_id: str, timestamp_ms: int) -> None:
        self._recovery_pending = False
        self.tracking._reconcile(timestamp_ms)
        self.store.log_event(
            timestamp_ms, self.config.process_id, "RECOVERY",
            "Live product matches checkpoint", product_id,
            self.current_product.run_id,
        )
        log.info(
            "Recovered active run run_id=%s product_id=%s",
            self.current_product.run_id, product_id,
        )
