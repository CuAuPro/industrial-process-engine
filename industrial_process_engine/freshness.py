"""Shared signal quality, source-clock and optional heartbeat validation."""

import math
from .domain import SignalValue, ProductFieldValue


def signal_is_valid(
    value: SignalValue | ProductFieldValue,
    timestamp_ms: int,
    timeout: int | None,
    clock_skew_tolerance_ms: int = 600_000,
) -> bool:
    return bool(
        value.quality
        and value.value is not None
        and value.timestamp_ms <= timestamp_ms + clock_skew_tolerance_ms
        and not (isinstance(value.value, float) and not math.isfinite(value.value))
        and (timeout is None or timestamp_ms - value.timestamp_ms <= timeout)
    )
