from __future__ import annotations

import argparse
import random
import time
from dataclasses import dataclass
from typing import Iterator
from industrial_process_engine import ProductFieldRegistry

from .common import PublishedMessage, publish_messages, publisher_parser

PROCESS_TOPIC = "demo/cnc/process"
ENTER_TOPIC = "demo/cnc/product/enter"
EXIT_TOPIC = "demo/cnc/product/exit"

product_fields = ProductFieldRegistry()
product_fields.input("expected_duration_s", output_type="double", capture="start", summary=False,
                     semantic={"unit": "s", "category": "context", "stale_after_ms": None})
product_fields.input("recipe_id", output_type="symbol", capture="start", summary=False)


@dataclass(frozen=True, slots=True)
class Settings:
    parts: int = 3
    samples_per_part: int = 8
    interval_s: float = 0.5
    seed: int | None = None


class DiscreteCncSimulator:
    """Generate one product lifecycle for every CNC machining cycle."""

    def __init__(self, settings: Settings, start_timestamp_ms: int | None = None) -> None:
        if settings.parts < 1 or settings.samples_per_part < 1 or settings.interval_s <= 0:
            raise ValueError("parts, samples_per_part and interval_s must be positive")
        self.settings = settings
        self.timestamp_ms = start_timestamp_ms or time.time_ns() // 1_000_000
        self.random = random.Random(settings.seed)

    def messages(self) -> Iterator[PublishedMessage]:
        for number in range(1, self.settings.parts + 1):
            product_id = f"CNC-{number:04d}"
            yield self._product(ENTER_TOPIC, product_id)
            self._advance()
            for sample in range(self.settings.samples_per_part):
                phase = sample / max(1, self.settings.samples_per_part - 1)
                load = 20.0 + 55.0 * (1.0 - abs(2.0 * phase - 1.0))
                load += self.random.uniform(-2.0, 2.0)
                temperature = 25.0 + 30.0 * phase + 0.1 * load
                oil_pressure = 3.5 + 0.02 * load + self.random.uniform(-0.1, 0.1)
                yield PublishedMessage(PROCESS_TOPIC, {
                    "Timestamp": self.timestamp_ms, "SpindleLoad": round(load, 3),
                    "Temperature": round(temperature, 3),
                    "OilPressure": round(oil_pressure, 3),
                    "CycleElapsedS": (sample + 1) * self.settings.interval_s,
                }, self.timestamp_ms)
                self._advance()
            yield self._product(EXIT_TOPIC, product_id)
            self._advance()

    def _product(self, topic: str, product_id: str) -> PublishedMessage:
        context = {"recipe_id": "demo-machining", "expected_duration_s":
                   (self.settings.samples_per_part + 1) * self.settings.interval_s} if topic == ENTER_TOPIC else {}
        return PublishedMessage(
            topic, {"Timestamp": self.timestamp_ms, "ProductId": product_id, "context": context},
            self.timestamp_ms,
        )

    def _advance(self) -> None:
        self.timestamp_ms += round(self.settings.interval_s * 1000)


def publish(args: argparse.Namespace) -> None:
    simulator = DiscreteCncSimulator(Settings(
        args.parts, args.samples_per_part, args.interval_s, args.seed,
    ))
    publish_messages(args, simulator.messages(), timestamp="flat")


def parse_args() -> argparse.Namespace:
    parser = publisher_parser("Publish discrete CNC demo cycles", "discrete-cnc-simulator")
    parser.add_argument("--parts", type=int, default=3)
    parser.add_argument("--samples-per-part", type=int, default=8)
    parser.add_argument("--interval-s", type=float, default=0.5)
    parser.add_argument("--seed", type=int)
    return parser.parse_args()


if __name__ == "__main__":
    publish(parse_args())
