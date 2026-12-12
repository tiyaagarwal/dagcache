"""Where did the build time go? Critical path, parallelism and a Chrome trace.

The *critical path* is the dependency chain with the largest total task duration: no
amount of extra parallelism can make the build faster than it. Comparing it with the
wall time separates "the DAG is inherently serial" from "workers were scarce or the
scheduler idled". The trace export opens in ``chrome://tracing`` or https://ui.perfetto.dev.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from dagcache.graph import Graph
from dagcache.scheduler import BuildReport, Status


@dataclass(frozen=True)
class CriticalPath:
    tasks: list[str]
    duration_s: float


def critical_path(graph: Graph, durations: Mapping[str, float]) -> CriticalPath:
    """Longest path by summed duration over the tasks in ``durations`` (others count 0).

    Linear in nodes + edges: one pass in topological order. Ties break towards the
    lexicographically smaller predecessor so the answer is deterministic.
    """
    best: dict[str, float] = {}
    prev: dict[str, str | None] = {}
    for n in graph.order:
        if n not in durations:
            continue
        cands = sorted((d for d in graph.deps[n] if d in best), key=lambda d: (-best[d], d))
        before = cands[0] if cands else None
        best[n] = durations[n] + (best[before] if before is not None else 0.0)
        prev[n] = before
    if not best:
        return CriticalPath([], 0.0)
    end = min(best, key=lambda n: (-best[n], n))
    path: list[str] = []
    node: str | None = end
    while node is not None:
        path.append(node)
        node = prev[node]
    return CriticalPath(path[::-1], best[end])


@dataclass(frozen=True)
class Timing:
    wall_s: float
    work_s: float
    """Sum of every task's duration (what one worker would need)."""
    critical: CriticalPath

    @property
    def parallelism(self) -> float:
        """Average number of tasks running at once."""
        return self.work_s / self.wall_s if self.wall_s > 0 else 0.0

    @property
    def overhead_s(self) -> float:
        """Wall time not explained by the critical path (waiting for workers, scheduling)."""
        return max(0.0, self.wall_s - self.critical.duration_s)


def analyse(graph: Graph, report: BuildReport) -> Timing:
    ran = {
        n: r.duration_s for n, r in report.tasks.items() if r.status is not Status.SKIPPED
    }
    return Timing(report.wall_s, sum(ran.values()), critical_path(graph, ran))


def format_timing(t: Timing) -> str:
    chain = " -> ".join(t.critical.tasks) or "(none)"
    return (
        f"critical path {t.critical.duration_s:.2f}s: {chain}\n"
        f"work {t.work_s:.2f}s over {t.wall_s:.2f}s wall = parallelism {t.parallelism:.1f}x, "
        f"{t.overhead_s:.2f}s off the critical path\n"
    )


def chrome_trace(report: BuildReport, graph: Graph | None = None) -> dict[str, Any]:
    """Trace Event Format document: one lane per concurrently busy worker slot.

    Lanes are assigned greedily by start time (interval partitioning), which uses the
    minimum number of lanes, i.e. the peak concurrency. Critical-path tasks are tagged.
    """
    on_path = set(analyse(graph, report).critical.tasks) if graph is not None else set()
    ran = sorted(
        (r for r in report.tasks.values() if r.status is not Status.SKIPPED),
        key=lambda r: (r.start_s, r.name),
    )
    lane_free: list[float] = []
    events: list[dict[str, Any]] = [
        {"name": "process_name", "ph": "M", "pid": 1, "args": {"name": "dagcache"}}
    ]
    for r in ran:
        lane = next((i for i, free in enumerate(lane_free) if free <= r.start_s), None)
        if lane is None:
            lane = len(lane_free)
            lane_free.append(0.0)
        lane_free[lane] = r.start_s + r.duration_s
        events.append({
            "name": r.name, "cat": str(r.status), "ph": "X", "pid": 1, "tid": lane,
            "ts": round(r.start_s * 1e6), "dur": max(1, round(r.duration_s * 1e6)),
            "args": {"status": str(r.status), "critical": r.name in on_path,
                     **({"reason": r.reason} if r.reason else {})},
        })
    return {"traceEvents": events, "displayTimeUnit": "ms"}
