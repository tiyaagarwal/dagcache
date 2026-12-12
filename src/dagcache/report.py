"""Build output: a JSON-lines event log and a human-readable summary table."""

from __future__ import annotations

import json
import threading
import time
from typing import IO, Any

from dagcache.cache import CacheStats
from dagcache.scheduler import BuildReport, Status, TaskReport

_TAIL = 2000
"""Bytes of stdout/stderr kept in an event; full logs stay in the CAS."""


def _tail(data: bytes) -> str:
    text = data[-_TAIL:].decode("utf-8", errors="replace")
    return ("..." + text) if len(data) > _TAIL else text


def task_event(r: TaskReport) -> dict[str, Any]:
    event: dict[str, Any] = {
        "event": "task",
        "task": r.name,
        "status": str(r.status),
        "duration_s": round(r.duration_s, 6),
    }
    if r.fingerprint:
        event["fingerprint"] = r.fingerprint
    if r.exit_code is not None:
        event["exit_code"] = r.exit_code
    if r.reason:
        event["reason"] = r.reason
    if r.violations:
        event["violations"] = list(r.violations)
    if r.status is Status.FAILED:
        event["stdout"] = _tail(r.stdout)
        event["stderr"] = _tail(r.stderr)
    return event


def summary_event(report: BuildReport, stats: CacheStats) -> dict[str, Any]:
    counts = {str(s): len(report.names(s)) for s in Status}
    return {
        "event": "summary",
        "ok": report.ok,
        "wall_s": round(report.wall_s, 6),
        "counts": counts,
        "cache": {"hits": stats.hits, "misses": stats.misses, "stores": stats.stores,
                  "evicted_corrupt": stats.evicted_corrupt, "remote_hits": stats.remote_hits,
                  "remote_uploads": stats.remote_uploads,
                  "remote_errors": stats.remote_errors},
    }


class EventLog:
    """Writes one JSON object per line; safe to call from the scheduler's callback."""

    def __init__(self, stream: IO[str]) -> None:
        self.stream = stream
        self._lock = threading.Lock()

    def write(self, event: dict[str, Any]) -> None:
        line = json.dumps({"ts": round(time.time(), 3), **event}, sort_keys=True)
        with self._lock:
            self.stream.write(line + "\n")
            self.stream.flush()

    def task(self, r: TaskReport) -> None:
        self.write(task_event(r))


def format_summary(report: BuildReport, stats: CacheStats) -> str:
    """Aligned table of tasks (slowest first) followed by a one-line total."""
    rows = sorted(report.tasks.values(), key=lambda r: (-r.duration_s, r.name))
    width = max((len(r.name) for r in rows), default=4)
    lines = [f"{'TASK':<{width}}  {'STATUS':<7}  {'TIME':>8}  NOTE"]
    for r in rows:
        note = r.reason or ("; ".join(r.violations) if r.violations else "")
        lines.append(
            f"{r.name:<{width}}  {r.status!s:<7}  {r.duration_s:>7.2f}s  {note}".rstrip()
        )
    parts = [f"{len(report.names(s))} {s}" for s in Status if report.names(s)]
    looked_up = stats.hits + stats.misses
    hit_rate = f", cache hit rate {stats.hits / looked_up:.0%}" if looked_up else ""
    if stats.remote_hits or stats.remote_uploads:
        hit_rate += f" ({stats.remote_hits} from remote, {stats.remote_uploads} uploaded)"
    verdict = "OK" if report.ok else "FAILED"
    lines.append(f"{verdict}: {', '.join(parts) or 'nothing to do'} "
                 f"in {report.wall_s:.2f}s{hit_rate}")
    return "\n".join(lines) + "\n"
