from __future__ import annotations

import math
from dataclasses import asdict
from typing import Any, Callable

from industrial_process_engine.config import AppConfig
from industrial_process_engine.domain import (
    ServiceState, WindowQuality,
)
from industrial_process_engine.storage.sqlite import SQLiteStore

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .lifecycle_coordinator import LifecycleCoordinator
    from .tracking_coordinator import TrackingCoordinator
    from .signal_coordinator import SignalAggregationCoordinator

class ProcessorStateManager:
    lifecycle: LifecycleCoordinator
    tracking: TrackingCoordinator
    signals: SignalAggregationCoordinator
    CHECKPOINT_INTERVAL_MS = 5_000

    def __init__(
        self, config: AppConfig, store: SQLiteStore, lifecycle: LifecycleCoordinator,
        tracking: TrackingCoordinator, signals: SignalAggregationCoordinator, *, clock: Callable[[], int],
    ) -> None:
        self.config = config
        self.store = store
        self._now = clock
        self.signals = signals
        self.tracking = tracking
        self.lifecycle = lifecycle
        self.last_checkpoint_ms = 0

    def reset_after_storage_reset(self) -> None:
        """Clear non-durable processor state after an authorized local reset."""
        if (
            self.lifecycle.service_state != ServiceState.PAUSED or self.lifecycle.current_product is not None
            or self.lifecycle.active_run_id is not None
            or bool(self.tracking.spatial_aggregator and self.tracking.spatial_aggregator.products)
        ):
            raise RuntimeError("processor must be paused and idle before reset")
        self.signals.reset()
        self.tracking.reset()
        self.lifecycle.reset()
        self.last_checkpoint_ms = 0

    def checkpoint(self, timestamp_ms: int | None = None) -> None:
        if (not self.lifecycle.current_product and not self.lifecycle.pending_product_id
                and self.lifecycle.active_run_id is None
                and not (self.tracking.spatial_aggregator and self.tracking.spatial_aggregator.products)
                and self.tracking.position_reset_timestamp_ms is None and not self.signals.consumption.metrics):
            self.store.delete_checkpoint(self.config.process_id)
            return
        timestamp_ms = timestamp_ms or self._now()
        payload = {
            "lifecycle": {**self.lifecycle.checkpoint_flags(), **self.tracking.checkpoint_flags()},
            **self.lifecycle.snapshot(), **self.tracking.snapshot(), **self.signals.snapshot(),
        }
        self.store.save_checkpoint(
            self.config.process_id,
            self.lifecycle.current_product.run_id if self.lifecycle.current_product else None,
            self.lifecycle.current_product.product_id if self.lifecycle.current_product else self.lifecycle.pending_product_id,
            payload, timestamp_ms,
        )
        self.last_checkpoint_ms = timestamp_ms

    def _restore(self, payload: dict[str, Any]) -> None:
        self.lifecycle.restore(payload)
        self.signals.restore(payload)
        self.tracking.restore(payload)
        self.tracking.reconcile_segment()
        self.last_checkpoint_ms = int(payload["updated_at"])

    def status(
        self, mqtt_connected: bool, questdb_ok: bool, *, mqtt_enabled: bool = True,
        opcua_enabled: bool = False, opcua_connected: bool = False,
    ) -> dict[str, Any]:
        process = None
        if self.lifecycle.current_product:
            now_ms = self._now()
            spatial_product = (
                self.tracking.spatial_aggregator.products.get(self.lifecycle.current_product.run_id)
                if self.tracking.spatial_aggregator is not None else None
            )
            process = {
                "run_id": self.lifecycle.current_product.run_id,
                "start_ts": min(product.start_ts for product in self.lifecycle.current_products),
                "products": [
                    {
                        "product_id": product.product_id,
                        "start_ts": product.start_ts,
                        "processing_duration_s": (now_ms - product.start_ts) / 1000.0,
                        "context": {
                            name: asdict(value) for name, value in product.context.items()
                        },
                    }
                    for product in self.lifecycle.current_products
                ],
                "state": "ACTIVE",
                "window": (
                    math.floor(spatial_product.position_m / self.config.aggregation.interval + 1e-12)
                    if spatial_product is not None else self.signals.aggregator.window_no
                ),
                "segment_no": None if spatial_product is not None else self.signals.aggregator.segment_no,
                "position_m": (
                    spatial_product.position_m if spatial_product is not None
                    else self.tracking.position.position_m if self.tracking.position is not None else None
                ),
            }
        elif self.lifecycle.active_run_id is not None:
            process = {
                "run_id": self.lifecycle.active_run_id,
                "start_ts": self.lifecycle.active_start_ts,
                "products": [],
                "state": "ACTIVE",
                "window": None,
                "segment_no": None,
                "position_m": None,
            }
        spatial_status = None
        if self.tracking.transport is not None and self.tracking.spatial_aggregator is not None:
            products = []
            for item in self.tracking.spatial_aggregator.products.values():
                head = item.position_m
                tail = None if item.material_length_m is None else head - item.material_length_m
                remaining = None
                if item.exit_coordinate_m is not None:
                    remaining = max(
                        0.0,
                        self.tracking.spatial_aggregator.drain_target_m(item.run_id) - item.position_m,
                    )
                products.append({
                    "run_id": item.run_id, "product_id": item.product_id,
                    "state": "DRAINING" if item.exit_coordinate_m is not None else "ACTIVE",
                    "start_ts": item.start_ts, "end_ts": item.end_ts,
                    "processing_duration_s": (
                        ((item.end_ts or self._now()) - item.start_ts) / 1000.0
                    ),
                    "material_length_m": item.material_length_m,
                    "head_position_m": head, "tail_position_m": tail,
                    "remaining_drain_m": remaining,
                })
            spatial_status = {
                "transport_position_m": self.tracking.transport.position_m,
                "transport_quality": (
                    str(WindowQuality.ESTIMATED_POSITION)
                    if (
                        self.tracking.transport.fallback_active and self.tracking.transport.speed_valid
                        and self.config.position is not None
                        and self.config.position.fallback_to_speed
                    )
                    else str(self.tracking.transport.status)
                ),
                "products": products,
            }
        model = self.config.process
        model_details = {
            "cycle": {"membership": model.membership, "close_run": model.close_run},
            "continuous": {"material_flow": True, "membership": "multiple", "close_run": "last_product_exit"},
            "transformation": {"genealogy": True, "close_run": "process_end"},
        }
        return {
            "process_id": self.config.process_id, "service_state": str(self.lifecycle.service_state),
            "model": model.model,
            "model_details": model_details[model.model],
            "axis": self.config.aggregation.mode if self.config.aggregation.enabled else None,
            "tracking_status": (
                str(self.tracking.transport.status) if self.tracking.transport is not None
                else str(self.tracking.position.status) if self.tracking.position is not None else None
            ),
            "spatial": spatial_status,
            "current_run": process,
            "pending_product_id": self.lifecycle.pending_product_id,
            "late_binding": {
                "provisional_run_id": self.lifecycle.provisional_run_id,
                "provisional_product_id": self.lifecycle.provisional_product_id,
                "timeout_reported": self.lifecycle.late_binding_timeout_reported,
                "unresolved_run_count": len(self.store.unresolved_runs(self.config.process_id)),
            } if self.lifecycle._uses_late_binding() else None,
            "position_reset_received": self.tracking.position_reset_timestamp_ms is not None,
            "segment_transition": {
                "signal_received": self.tracking.pending_segment_signal_timestamp_ms is not None,
                "reset_received": self.tracking.pending_segment_reset_timestamp_ms is not None,
                "waiting_for_rebase": self.tracking.segment_rebase_pending or self.tracking.product_rebase_pending,
            } if self.tracking._uses_segment_reset() else None,
            "mqtt_enabled": mqtt_enabled, "mqtt_connected": mqtt_connected,
            "opcua_enabled": opcua_enabled, "opcua_connected": opcua_connected,
            "sqlite_ok": self.store.healthcheck(), "questdb_ok": questdb_ok,
            "pending_sync": self.store.pending_count(self.config.process_id),
        }

    def checkpoint_if_due(self, timestamp_ms: int) -> None:
        if self.lifecycle.current_product and timestamp_ms - self.last_checkpoint_ms >= self.CHECKPOINT_INTERVAL_MS:
            self.checkpoint(timestamp_ms)
