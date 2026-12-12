"""Human-friendly sizes (``512M``, ``2GiB``) and durations (``90s``, ``7d``) for the CLI."""

from __future__ import annotations

import re

_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([kmgt]?)(i?b?)\s*$", re.IGNORECASE)
_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([smhdw]?)\s*$", re.IGNORECASE)
_SCALE = {"": 0, "k": 1, "m": 2, "g": 3, "t": 4}
_SECONDS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


def parse_size(text: str) -> int:
    """Bytes in ``text``. Suffixes K/M/G/T are binary (1K = 1024), as in ``du -h``."""
    m = _SIZE_RE.match(text)
    if m is None or (m.group(3).lower() == "i"):
        raise ValueError(f"invalid size {text!r} (examples: 1048576, 500M, 2GiB)")
    return int(float(m.group(1)) * 1024 ** _SCALE[m.group(2).lower()])


def parse_duration(text: str) -> float:
    """Seconds in ``text``: a number with an optional s/m/h/d/w suffix."""
    m = _DURATION_RE.match(text)
    if m is None:
        raise ValueError(f"invalid duration {text!r} (examples: 90, 30m, 12h, 7d)")
    return float(m.group(1)) * _SECONDS[m.group(2).lower()]


def format_size(n: int) -> str:
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024 or unit == "GiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    raise AssertionError("unreachable")  # pragma: no cover
