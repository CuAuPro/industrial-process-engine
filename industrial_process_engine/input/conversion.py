from __future__ import annotations

import math
from typing import Any


def coerce_signal_value(value: Any, target: str) -> Any:
    if value is None:
        raise ValueError("missing signal value")
    if target == "string":
        return str(value)
    if target == "bool":
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"true", "1", "on", "yes"}:
                return True
            if normalized in {"false", "0", "off", "no"}:
                return False
            raise ValueError(f"cannot convert {value!r} to bool")
        return bool(value)
    if target == "int":
        return int(value)
    if target == "float":
        converted = float(value)
        if not math.isfinite(converted):
            raise ValueError("non-finite signal value")
        return converted
    raise ValueError(f"unsupported signal type: {target}")
