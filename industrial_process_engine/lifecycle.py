"""Synchronous application lifecycle policy and detached, immutable input snapshots."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Callable, Mapping

from .domain import ProcessEvent, SignalValue, ProductFieldValue
from .freshness import signal_is_valid


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (tuple, list)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze(item) for item in value)
    return value


@dataclass(frozen=True, slots=True)
class SignalSnapshot:
    value: Any
    quality: bool
    timestamp_ms: int


def snapshot_signals(
    state: Mapping[str, SignalValue | ProductFieldValue],
    timestamp_ms: int | None = None,
    timeout: int | None = None,
    overrides: Mapping[str, int | None] | None = None,
    clock_skew_tolerance_ms: int = 600_000,
) -> Mapping[str, SignalSnapshot]:
    return MappingProxyType(
        {
            name: SignalSnapshot(
                _freeze(value.value),
                value.quality
                if timestamp_ms is None
                else signal_is_valid(
                    value,
                    timestamp_ms,
                    (overrides or {}).get(name, timeout),
                    clock_skew_tolerance_ms,
                ),
                value.timestamp_ms,
            )
            for name, value in state.items()
        }
    )


@dataclass(frozen=True, slots=True)
class ProductView:
    run_id: str
    product_id: str
    start_ts: int
    context: Mapping[str, SignalSnapshot]

    def field(self, name: str) -> Any:
        value = self.context.get(name)
        return value.value if value and value.quality else None


@dataclass(frozen=True, slots=True)
class ProcessView:
    run_id: str
    start_ts: int | None
    products: tuple[ProductView, ...]


@dataclass(frozen=True, slots=True)
class LifecycleContext:
    timestamp_ms: int
    signals: Mapping[str, SignalSnapshot]
    previous_signals: Mapping[str, SignalSnapshot]
    changed_signals: frozenset[str]
    process: ProcessView | None
    awaiting_live_confirmation: bool


LifecyclePolicy = Callable[[LifecycleContext], tuple[ProcessEvent, ...]]
