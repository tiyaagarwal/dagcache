"""Parallel, cache-aware execution of a task DAG.

The main thread owns all scheduling state; worker threads only fingerprint, look up,
run and store a single task and hand back a :class:`TaskReport`. A task's fingerprint
is computed when it becomes ready (not up front), because its inputs may be files that
its dependencies produce.

Ready tasks are started in order of decreasing *height* (the longest chain of tasks
that transitively wait on them), so the critical path is never starved by cheap leaves
when workers are scarce. Ties break by name, which keeps runs with ``jobs=1``
deterministic.
"""

from __future__ import annotations

import heapq
import os
import time
from collections.abc import Callable, Iterable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field, replace
from enum import StrEnum

from dagcache.cache import LocalCache
from dagcache.config import Config, Task
from dagcache.graph import Graph
from dagcache.hashing import digest_inputs, expand_globs, fingerprint
from dagcache.runner import RunResult, run_task


class Status(StrEnum):
    BUILT = "built"
    CACHED = "cached"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass(frozen=True)
class TaskReport:
    name: str
    status: Status
    fingerprint: str | None = None
    duration_s: float = 0.0
    exit_code: int | None = None
    stdout: bytes = b""
    stderr: bytes = b""
    reason: str = ""


@dataclass
class BuildReport:
    tasks: dict[str, TaskReport] = field(default_factory=dict)
    wall_s: float = 0.0

    @property
    def ok(self) -> bool:
        return all(r.status in (Status.BUILT, Status.CACHED) for r in self.tasks.values())

    def names(self, status: Status) -> list[str]:
        return sorted(n for n, r in self.tasks.items() if r.status is status)


@dataclass(frozen=True)
class Options:
    jobs: int = field(default_factory=lambda: os.cpu_count() or 1)
    use_cache: bool = True
    """When false, cached results are ignored (but fresh results are still stored)."""
    keep_going: bool = False
    """When false, no new task is started after the first failure."""

    def __post_init__(self) -> None:
        if self.jobs < 1:
            raise ValueError("jobs must be >= 1")


EventSink = Callable[[TaskReport], None]


def _failure_reason(task: Task, result: RunResult) -> str:
    if result.timed_out:
        return f"timed out after {task.timeout:g}s"
    return f"exit code {result.exit_code}"


class Executor:
    def __init__(
        self,
        cfg: Config,
        cache: LocalCache,
        options: Options | None = None,
        on_event: EventSink | None = None,
    ) -> None:
        self.cfg = cfg
        self.cache = cache
        self.options = options or Options()
        self.graph = Graph.from_config(cfg)
        self.on_event = on_event
        self._height = self._heights()

    def _heights(self) -> dict[str, int]:
        height: dict[str, int] = {}
        for n in reversed(self.graph.order):
            height[n] = 1 + max((height[m] for m in self.graph.dependents[n]), default=-1)
        return height

    # -- worker side -------------------------------------------------------------------

    def _execute(self, name: str, dep_fps: dict[str, str]) -> TaskReport:
        start = time.monotonic()
        try:
            report = self._execute_inner(name, dep_fps)
        except Exception as e:  # any error fails just this task, never the scheduler
            report = TaskReport(name, Status.FAILED, reason=f"{type(e).__name__}: {e}")
        return replace(report, duration_s=time.monotonic() - start)

    def _execute_inner(self, name: str, dep_fps: dict[str, str]) -> TaskReport:
        task = self.cfg.tasks[name]
        root = self.cfg.root
        fp = fingerprint(task, digest_inputs(root, task.inputs), dep_fps)
        if self.options.use_cache:
            hit = self.cache.restore(fp, root, task.outputs)
            if hit is not None:
                return TaskReport(
                    name, Status.CACHED, fp, exit_code=hit.manifest.exit_code,
                    stdout=hit.stdout, stderr=hit.stderr,
                )
        result = run_task(task, root)
        if not result.ok:
            return TaskReport(
                name, Status.FAILED, fp, exit_code=result.exit_code, stdout=result.stdout,
                stderr=result.stderr, reason=_failure_reason(task, result),
            )
        missing = [p for p in task.outputs if not expand_globs(root, [p])]
        if missing:
            return TaskReport(
                name, Status.FAILED, fp, exit_code=0, stdout=result.stdout,
                stderr=result.stderr, reason=f"declared outputs not produced: {missing}",
            )
        self.cache.store(
            fp, root, task.outputs, stdout=result.stdout, stderr=result.stderr,
            exit_code=result.exit_code, duration_s=result.duration_s,
        )
        return TaskReport(
            name, Status.BUILT, fp, exit_code=0, stdout=result.stdout, stderr=result.stderr
        )

    # -- scheduler side ----------------------------------------------------------------

    def run(self, targets: Iterable[str] | None = None) -> BuildReport:
        """Build ``targets`` (default: every task) and everything they depend on."""
        targets = list(targets) if targets is not None else list(self.cfg.tasks)
        unknown = sorted(set(targets) - set(self.cfg.tasks))
        if unknown:
            raise KeyError(f"unknown task(s): {', '.join(unknown)}")
        wanted = self.graph.closure(targets)
        waiting = {n: len(self.graph.deps[n]) for n in wanted}
        ready: list[tuple[int, str]] = []
        for n, count in waiting.items():
            if count == 0:
                heapq.heappush(ready, (-self._height[n], n))

        report = BuildReport()
        started = time.monotonic()
        stopped = False

        def record(r: TaskReport) -> None:
            report.tasks[r.name] = r
            if self.on_event is not None:
                self.on_event(r)

        with ThreadPoolExecutor(max_workers=self.options.jobs) as pool:
            running: dict[Future[TaskReport], str] = {}
            while ready or running:
                while ready and not stopped and len(running) < self.options.jobs:
                    _, n = heapq.heappop(ready)
                    dep_fps = {d: report.tasks[d].fingerprint or "" for d in self.graph.deps[n]}
                    running[pool.submit(self._execute, n, dep_fps)] = n
                if not running:
                    break
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for fut in sorted(done, key=lambda f: running[f]):
                    del running[fut]
                    r = fut.result()
                    record(r)
                    if r.status is Status.FAILED:
                        for m in sorted(self.graph.dependents_closure([r.name]) - {r.name}):
                            if m in wanted and m not in report.tasks:
                                record(TaskReport(
                                    m, Status.SKIPPED, reason=f"dependency {r.name!r} failed"
                                ))
                        stopped = stopped or not self.options.keep_going
                        continue
                    for m in self.graph.dependents[r.name]:
                        if m not in wanted:
                            continue
                        waiting[m] -= 1
                        if waiting[m] == 0 and m not in report.tasks:
                            heapq.heappush(ready, (-self._height[m], m))

        for n in self.graph.order:
            if n in wanted and n not in report.tasks:
                record(TaskReport(n, Status.SKIPPED, reason="build stopped after a failure"))
        report.wall_s = time.monotonic() - started
        return report
