from __future__ import annotations

import math
import re

_CAPACITY = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([kmgt]?i?b)?\s*$", re.IGNORECASE)
_DURATION = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)?\s*$", re.IGNORECASE)


def parse_capacity_mib(value: str, *, allow_zero: bool = False) -> int:
    match = _CAPACITY.fullmatch(value)
    if match is None:
        raise ValueError(f"invalid capacity {value!r}; use values such as 512MiB, 20GiB, or 1TB")
    number = float(match.group(1))
    unit = (match.group(2) or "mib").lower()
    factors = {
        "b": 1 / (1024 * 1024),
        "kb": 1000 / (1024 * 1024),
        "kib": 1 / 1024,
        "mb": 1_000_000 / (1024 * 1024),
        "mib": 1,
        "gb": 1_000_000_000 / (1024 * 1024),
        "gib": 1024,
        "tb": 1_000_000_000_000 / (1024 * 1024),
        "tib": 1024 * 1024,
    }
    factor = factors.get(unit)
    if factor is None:
        raise ValueError(f"unsupported capacity unit: {unit}")
    result = math.ceil(number * factor)
    if result < 1 and not (allow_zero and number == 0):
        raise ValueError("capacity must be at least 1 MiB")
    return result


def parse_duration_seconds(value: str) -> float:
    match = _DURATION.fullmatch(value)
    if match is None:
        raise ValueError(f"invalid duration {value!r}; use values such as 30s, 5m, or 2h")
    number = float(match.group(1))
    unit = (match.group(2) or "s").lower()
    factors = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86_400.0}
    return number * factors[unit]
