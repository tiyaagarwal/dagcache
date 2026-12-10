"""Property tests: the scheduler is correct for arbitrary DAGs, job counts and failures."""

import tempfile
import threading
import time
from pathlib import Path
from unittest import mock

from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.cache import LocalCache
from dagcache.config import Config, Task
from dagcache.graph import Graph
from dagcache.runner import RunResult
from dagcache.scheduler import Executor, Options, Status


@st.composite
def dags(draw: st.DrawFn) -> dict[str, tuple[str, ...]]:
    n = draw(st.integers(min_value=1, max_value=12))
    names = [f"t{i}" for i in range(n)]
    deps: dict[str, tuple[str, ...]] = {}
    for i, name in enumerate(names):
        # Edges only point to lower indices, so the graph is acyclic by construction.
        chosen = draw(st.sets(st.sampled_from(names[:i]), max_size=3)) if i else set()
        deps[name] = tuple(sorted(chosen))
    return deps


class FakeRunner:
    """Stands in for ``run_task``; records start/finish order instead of forking."""

    def __init__(self, failing: set[str]) -> None:
        self.failing = failing
        self.lock = threading.Lock()
        self.clock = 0
        self.started: dict[str, int] = {}
        self.finished: dict[str, int] = {}
        self.active = 0
        self.peak = 0

    def _tick(self) -> int:
        self.clock += 1
        return self.clock

    def __call__(self, task: Task, workspace: Path, **_: object) -> RunResult:
        with self.lock:
            assert task.name not in self.started, "task ran twice"
            self.started[task.name] = self._tick()
            self.active += 1
            self.peak = max(self.peak, self.active)
        time.sleep(0.001)
        with self.lock:
            self.finished[task.name] = self._tick()
            self.active -= 1
        code = 1 if task.name in self.failing else 0
        return RunResult(exit_code=code, stdout=b"", stderr=b"", duration_s=0.0)


def run(
    deps: dict[str, tuple[str, ...]], failing: set[str], jobs: int, keep_going: bool
) -> tuple[FakeRunner, dict[str, Status]]:
    fake = FakeRunner(failing)
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        # Distinct commands: identical actions would (correctly) share one cache entry.
        cfg = Config(root, {n: Task(n, f": {n}", deps=ds) for n, ds in deps.items()})
        ex = Executor(cfg, LocalCache.for_project(root), Options(jobs=jobs, keep_going=keep_going))
        with mock.patch("dagcache.scheduler.run_task", fake):
            report = ex.run()
    return fake, {n: r.status for n, r in report.tasks.items()}


@settings(max_examples=60, deadline=None)
@given(deps=dags(), jobs=st.integers(1, 4))
def test_every_task_starts_after_all_its_deps_finish(
    deps: dict[str, tuple[str, ...]], jobs: int
) -> None:
    fake, statuses = run(deps, set(), jobs, keep_going=False)
    assert set(statuses.values()) == {Status.BUILT}
    assert set(fake.started) == set(deps)
    for n, ds in deps.items():
        for d in ds:
            assert fake.finished[d] < fake.started[n]
    assert fake.peak <= jobs


@settings(max_examples=60, deadline=None)
@given(data=st.data(), jobs=st.integers(1, 4))
def test_keep_going_skips_exactly_the_dependents_of_failures(
    data: st.DataObject, jobs: int
) -> None:
    deps = data.draw(dags())
    failing = data.draw(st.sets(st.sampled_from(sorted(deps))))
    fake, statuses = run(deps, failing, jobs, keep_going=True)
    graph = Graph(deps)
    # A task is reachable iff none of its strict ancestors failed.
    blocked = graph.dependents_closure(failing)
    for n in deps:
        ancestors = graph.closure([n]) - {n}
        if ancestors & failing:
            assert statuses[n] is Status.SKIPPED
            assert n not in fake.started
        elif n in failing:
            assert statuses[n] is Status.FAILED
        else:
            assert statuses[n] is Status.BUILT
            assert n not in blocked


@settings(max_examples=40, deadline=None)
@given(data=st.data(), jobs=st.integers(1, 4))
def test_fail_fast_never_starts_a_task_after_a_failure_is_seen(
    data: st.DataObject, jobs: int
) -> None:
    deps = data.draw(dags())
    failing = data.draw(st.sets(st.sampled_from(sorted(deps)), min_size=1))
    fake, statuses = run(deps, failing, jobs, keep_going=False)
    assert set(statuses) == set(deps)
    failed_at = min(fake.finished[n] for n in failing if n in fake.finished)
    # Tasks already running when the failure lands may finish, but with one worker
    # nothing can be in flight, so nothing at all starts afterwards.
    if jobs == 1:
        assert all(t < failed_at for t in fake.started.values())
    assert sum(s is Status.FAILED for s in statuses.values()) >= 1
