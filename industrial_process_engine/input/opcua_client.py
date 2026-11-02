from __future__ import annotations

import time
from datetime import datetime

from industrial_connect.errors import IndustrialConnectError
from industrial_connect.opcua import OpcUaClient as Connector
from industrial_process_engine.domain import SignalBatch, SignalUpdate
from .conversion import coerce_signal_value
from .notification_input import NotificationInput


class OpcUaClient(NotificationInput):
    """Map native OPC UA observations to normalized engine signals."""

    def __init__(self, config, mappings, output, connector_factory=None):
        super().__init__((connector_factory or Connector)(config.connection), output)
        self.mapping_by_name = {mapping.name: mapping for mapping in mappings}
        self.mapping_by_node = {mapping.node_id: mapping for mapping in mappings}
        subscribed = [mapping for mapping in mappings if mapping.subscribe]
        if subscribed:
            self.client.subscribe(
                [mapping.node_id for mapping in subscribed],
                publishing_interval_ms=config.publishing_interval_ms,
                sampling_interval_ms={
                    mapping.node_id: mapping.sampling_interval_ms
                    if mapping.sampling_interval_ms is not None
                    else config.sampling_interval_ms
                    for mapping in subscribed
                },
                queue_size=config.queue_size,
            )

    def read_many(self, names, reason="explicit_read"):
        names = tuple(names)
        if len(names) != len(set(names)):
            raise ValueError("duplicate OPC UA mapping name in read request")
        if set(names) - self.mapping_by_name.keys():
            raise ValueError("unknown OPC UA mapping name")
        mappings = [self.mapping_by_name[name] for name in names]
        now = self._now()
        try:
            values = self.client.read_many([mapping.node_id for mapping in mappings])
        except IndustrialConnectError:
            return SignalBatch(
                tuple(self._bad(mapping, now) for mapping in mappings),
                now,
                "opcua",
                reason,
                ("OPC UA batch read failed",),
            )
        if len(values) != len(mappings):
            raise ValueError("OPC UA batch read returned an unexpected result count")
        return self._batch(values, now, reason)

    def parse(self, notification):
        return self._batch(
            notification.values,
            self._now(),
            "subscription" if notification.kind == "data" else notification.kind,
        )

    def _batch(self, values, now, reason):
        updates, errors = [], []
        for value in values:
            mapping = self.mapping_by_node[value.node_id]
            source = self._timestamp(value.source_timestamp)
            server = self._timestamp(value.server_timestamp)
            if not value.status_code.is_good():
                updates.append(self._bad(mapping, now, source, server))
                errors.append(f"{mapping.name}: bad OPC UA status")
                continue
            raw = (
                "" if value.value is None and mapping.type == "string" else value.value
            )
            try:
                converted = coerce_signal_value(raw, mapping.type)
            except (TypeError, ValueError):
                updates.append(self._bad(mapping, now, source, server))
                errors.append(f"{mapping.name}: invalid OPC UA value")
                continue
            timestamp = (
                source if source is not None else server if server is not None else now
            )
            updates.append(
                SignalUpdate(
                    mapping.name,
                    converted,
                    True,
                    timestamp,
                    mapping.node_id,
                    "opcua",
                    source,
                    server,
                )
            )
        batch_ts = (
            max((update.timestamp_ms for update in updates), default=now)
            if reason == "subscription"
            else now
        )
        return SignalBatch(tuple(updates), batch_ts, "opcua", reason, tuple(errors))

    @staticmethod
    def _bad(mapping, now, source=None, server=None):
        return SignalUpdate(
            mapping.name, None, False, now, mapping.node_id, "opcua", source, server
        )

    @staticmethod
    def _timestamp(value):
        return int(value.timestamp() * 1000) if isinstance(value, datetime) else None

    @staticmethod
    def _now():
        return time.time_ns() // 1_000_000
