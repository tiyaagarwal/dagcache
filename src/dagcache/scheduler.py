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
from pathlib import Path

from dagcache.action_cache import Manifest
from dagcache.cache import LocalCache
from dagcache.config import Config, Task
from dagcache.explain import History, Snapshot
from dagcache.graph import Graph
from dagcache.hashing import digest_inputs, expand_globs
from dagcache.outputs import restore_outputs
from dagcache.runner import RunResult, run_task
from dagcache.sandbox import Audit, audit, create_sandbox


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
    violations: tuple[str, ...] = ()
    """Hermeticity problems found by the sandbox audit (hermetic mode only)."""
    start_s: float = 0.0
    """When the task started, in seconds since the build started (0 for skipped tasks)."""
    output_key: str | None = None
    """Digest of the task's output tree (see :meth:`Manifest.output_key`)."""

    def dep_key(self, early_cutoff: bool) -> str:
        """What a dependent's fingerprint records about this task."""
        if early_cutoff and self.output_key is not None:
            return f"out:{self.output_key}"
        return self.fingerprint or ""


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
    hermetic: bool = False
    """Run each task in a sandbox holding only its declared inputs and direct deps' outputs."""
    strict: bool = False
    """Fail tasks whose sandbox audit finds violations (requires ``hermetic``)."""
    verify: bool = False
    """Ignore cached results, run every task twice in separate sandboxes and fail it if
    its outputs differ between the runs (requires ``hermetic``)."""
    early_cutoff: bool = False
    """Key dependents on their dependencies' output digests instead of fingerprints, so a
    dependency that re-runs but produces identical outputs does not invalidate them.
    Sound when tasks influence each other only through declared outputs (``strict``)."""

    def __post_init__(self) -> None:
        if self.jobs < 1:
            raise ValueError("jobs must be >= 1")
        if self.strict and not self.hermetic:
            raise ValueError("strict mode requires hermetic mode")
        if self.verify and not self.hermetic:
            raise ValueError("verify mode requires hermetic mode")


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
        history: History | None = None,
    ) -> None:
        self.cfg = cfg
        self.history = history
        self.cache = cache
        self.options = options or Options()
        self.graph = Graph.from_config(cfg)
        self.on_event = on_event
        self._height = self._heights()
        self._build_start = time.monotonic()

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
        return replace(
            report, duration_s=time.monotonic() - start, start_s=start - self._build_start
        )

    def _execute_inner(self, name: str, dep_fps: dict[str, str]) -> TaskReport:
        task = self.cfg.tasks[name]
        snap = Snapshot.of(task, digest_inputs(self.cfg.root, task.inputs), dep_fps)
        report = self._lookup_or_run(task, snap.fingerprint)
        if self.history is not None and report.status is not Status.FAILED:
            self.history.save(name, snap)
        return report

    def _lookup_or_run(self, task: Task, fp: str) -> TaskReport:
        name, root = task.name, self.cfg.root
        if self.options.use_cache and not self.options.verify:
            hit = self.cache.restore(fp, root, task.outputs)
            if hit is not None:
                return TaskReport(
                    name, Status.CACHED, fp, exit_code=hit.manifest.exit_code,
                    stdout=hit.stdout, stderr=hit.stderr, output_key=hit.manifest.output_key(),
                )
        if not self.options.hermetic:
            return self._finish(task, fp, root, run_task(task, root), Audit())[0]
        sbx = create_sandbox(
            root, self._sandbox_files(task), self.cache.directory / "sandbox", task.outputs
        )
        try:
            result = run_task(task, sbx.path)
            aud = audit(sbx, task.outputs) if result.ok else Audit()
            verify = result.ok and self.options.verify
            unstable = self._rerun_and_compare(task, sbx.path) if verify else []
            report, manifest = self._finish(task, fp, sbx.path, result, aud, unstable)
            if manifest is not None:
                # Outputs leave the sandbox only through the CAS, so the project sees
                # exactly the bytes a later cache hit would restore.
                restore_outputs(root, manifest.outputs, self.cache.cas, patterns=task.outputs)
            return report
        finally:
            sbx.remove()

    def _rerun_and_compare(self, task: Task, first: Path) -> list[str]:
        """Run ``task`` again in a fresh sandbox; return the outputs that differ."""
        other = create_sandbox(
            self.cfg.root, self._sandbox_files(task), self.cache.directory / "sandbox",
            task.outputs,
        )
        try:
            again = run_task(task, other.path)
            if not again.ok:
                return [f"<second run failed: {_failure_reason(task, again)}>"]
            a = digest_inputs(first, task.outputs)
            b = digest_inputs(other.path, task.outputs)
            return sorted(p for p in a.keys() | b.keys() if a.get(p) != b.get(p))
        finally:
            other.remove()

    def _sandbox_files(self, task: Task) -> list[str]:
        root = self.cfg.root
        files = set(expand_globs(root, task.inputs))
        for d in task.deps:
            files.update(expand_globs(root, self.cfg.tasks[d].outputs))
        return sorted(files)

    def _finish(
        self,
        task: Task,
        fp: str,
        workspace: Path,
        result: RunResult,
        aud: Audit,
        unstable: list[str] | None = None,
    ) -> tuple[TaskReport, Manifest | None]:
        """Turn a finished run into a report; successful runs are stored in the cache."""
        base = TaskReport(
            task.name, Status.FAILED, fp, exit_code=result.exit_code, stdout=result.stdout,
            stderr=result.stderr, violations=tuple(aud.messages()),
        )
        if not result.ok:
            return replace(base, reason=_failure_reason(task, result)), None
        missing = [p for p in task.outputs if not expand_globs(workspace, [p])]
        if missing:
            return replace(base, reason=f"declared outputs not produced: {missing}"), None
        if unstable:
            return replace(base, reason=f"non-deterministic outputs: {unstable}"), None
        if self.options.strict and not aud.clean:
            reason = "hermeticity violations: " + "; ".join(aud.messages())
            return replace(base, reason=reason), None
        manifest = self.cache.store(
            fp, workspace, task.outputs, stdout=result.stdout, stderr=result.stderr,
            exit_code=result.exit_code, duration_s=result.duration_s,
        )
        return replace(base, status=Status.BUILT, output_key=manifest.output_key()), manifest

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
        started = self._build_start = time.monotonic()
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
                    cutoff = self.options.early_cutoff
                    dep_fps = {d: report.tasks[d].dep_key(cutoff) for d in self.graph.deps[n]}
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
