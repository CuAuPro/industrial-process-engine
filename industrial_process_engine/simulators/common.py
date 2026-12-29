from __future__ import annotations

import argparse
import json
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Literal


@dataclass(frozen=True, slots=True)
class PublishedMessage:
    topic: str
    payload: dict[str, Any]
    timestamp_ms: int | None = None

    def json(self) -> str:
        return json.dumps(self.payload, separators=(",", ":"))


def envelope(timestamp_ms: int, values: dict[str, Any]) -> dict[str, Any]:
    return {
        "timestamp": timestamp_ms,
        "values": [
            {"id": name, "v": value, "q": True, "t": timestamp_ms}
            for name, value in values.items()
        ],
    }


def retimestamp_value_array(message: PublishedMessage, timestamp_ms: int) -> PublishedMessage:
    """Give a generated value-array message its actual live publication time."""
    payload = dict(message.payload)
    payload["timestamp"] = timestamp_ms
    payload["values"] = [
        {**item, "t": timestamp_ms} for item in payload.get("values", [])
    ]
    return PublishedMessage(message.topic, payload, timestamp_ms)


def mqtt_client(args: Any) -> Any:
    from industrial_connect.mqtt import MqttClient, MqttConfig

    client = MqttClient(MqttConfig(host=args.host, port=args.port, tls=False,
        client_id=args.client_id, username=args.username, password=args.password))
    client.connect()
    return client


def publisher_parser(description: str, client_id: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--qos", type=int, choices=(0, 1, 2), default=1)
    parser.add_argument("--client-id", default=client_id)
    parser.add_argument("--username")
    parser.add_argument("--password")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--no-sleep", action="store_true")
    return parser


def publish_messages(
    args: argparse.Namespace, messages: Iterable[PublishedMessage], *,
    timestamp: Literal["source", "flat", "value_array"] = "source",
    pace_by_timestamp: bool = False,
) -> None:
    client = None if args.dry_run else mqtt_client(args)
    previous_source_timestamp = None
    last_live_timestamp = 0
    try:
        for message in messages:
            if pace_by_timestamp:
                source_timestamp = message.timestamp_ms
                assert source_timestamp is not None
                if not args.no_sleep and previous_source_timestamp is not None:
                    time.sleep(max(0.0, (source_timestamp - previous_source_timestamp) / 1000.0))
                previous_source_timestamp = source_timestamp
            if client is None:
                print(message.topic, message.json())
            else:
                if timestamp == "flat":
                    message = PublishedMessage(message.topic, {**message.payload, "Timestamp": time.time_ns() // 1_000_000})
                elif timestamp == "value_array":
                    last_live_timestamp = max(last_live_timestamp + 1, time.time_ns() // 1_000_000)
                    message = retimestamp_value_array(message, last_live_timestamp)
                client.publish(message.topic, message.json(), qos=args.qos, wait=True)
            if not pace_by_timestamp and not args.no_sleep:
                time.sleep(args.interval_s)
    finally:
        if client is not None:
            client.close()
