import threading
import time
from pathlib import Path

import pytest

from dagcache.cache import LocalCache
from dagcache.config import Config, parse_config
from dagcache.scheduler import Executor, Options, Status, TaskReport


def project(tmp_path: Path, toml: str) -> Config:
    return parse_config(toml, tmp_path)


def build(
    cfg: Config, targets: list[str] | None = None, **opts: object
) -> tuple[Executor, list[TaskReport]]:
    events: list[TaskReport] = []
    ex = Executor(cfg, LocalCache.for_project(cfg.root), Options(**opts),  # type: ignore[arg-type]
                  on_event=events.append)
    ex_report = ex.run(targets)
    assert set(ex_report.tasks) == {e.name for e in events}
    return ex, events


DIAMOND = """
[task.a]
cmd = "echo a >> log"
[task.b]
cmd = "echo b >> log"
deps = ["a"]
[task.c]
cmd = "echo c >> log"
deps = ["a"]
[task.d]
cmd = "echo d >> log"
deps = ["b", "c"]
"""


def test_runs_every_task_in_dependency_order(tmp_path: Path) -> None:
    _, events = build(project(tmp_path, DIAMOND), jobs=1)
    assert [e.name for e in events] == ["a", "b", "c", "d"]
    assert all(e.status is Status.BUILT for e in events)
    assert (tmp_path / "log").read_text().split() == ["a", "b", "c", "d"]


def test_targets_limit_build_to_their_closure(tmp_path: Path) -> None:
    _, events = build(project(tmp_path, DIAMOND), ["b"], jobs=1)
    assert [e.name for e in events] == ["a", "b"]


def test_unknown_target_rejected(tmp_path: Path) -> None:
    cfg = project(tmp_path, DIAMOND)
    with pytest.raises(KeyError, match="nope"):
        Executor(cfg, LocalCache.for_project(tmp_path)).run(["nope"])


def test_jobs_must_be_positive() -> None:
    with pytest.raises(ValueError):
        Options(jobs=0)


FAILING = """
[task.ok]
cmd = "true"
[task.bad]
cmd = "echo boom >&2; exit 4"
[task.after_bad]
cmd = "true"
deps = ["bad"]
[task.after_after]
cmd = "true"
deps = ["after_bad", "ok"]
"""


def test_failure_skips_transitive_dependents_and_keep_going_runs_the_rest(
    tmp_path: Path,
) -> None:
    ex, events = build(project(tmp_path, FAILING), jobs=1, keep_going=True)
    by = {e.name: e for e in events}
    assert by["bad"].status is Status.FAILED
    assert by["bad"].reason == "exit code 4" and by["bad"].stderr == b"boom\n"
    assert by["ok"].status is Status.BUILT
    assert by["after_bad"].status is Status.SKIPPED
    assert by["after_after"].status is Status.SKIPPED
    assert "bad" in by["after_bad"].reason


def test_without_keep_going_nothing_new_starts_after_a_failure(tmp_path: Path) -> None:
    # Height-first ordering starts "bad" (height 2) before "ok" (height 1).
    _, events = build(project(tmp_path, FAILING), jobs=1)
    by = {e.name: e for e in events}
    assert by["bad"].status is Status.FAILED
    assert by["ok"].status is Status.SKIPPED
    assert by["ok"].reason == "build stopped after a failure"


def test_failed_tasks_are_not_cached(tmp_path: Path) -> None:
    cfg = project(tmp_path, '[task.bad]\ncmd = "echo x >> n; exit 1"\n')
    build(cfg)
    _, events = build(cfg)
    assert events[0].status is Status.FAILED
    assert (tmp_path / "n").read_text() == "x\nx\n"


def test_missing_declared_output_fails_the_task(tmp_path: Path) -> None:
    cfg = project(tmp_path, '[task.t]\ncmd = "true"\noutputs = ["out.txt"]\n')
    _, events = build(cfg)
    assert events[0].status is Status.FAILED
    assert "out.txt" in events[0].reason


def test_internal_error_fails_only_that_task(tmp_path: Path) -> None:
    outside = tmp_path.parent / f"{tmp_path.name}-outside.txt"
    outside.write_text("secret")
    (tmp_path / "link.txt").symlink_to(outside)
    cfg = project(
        tmp_path,
        '[task.t]\ncmd = "true"\ninputs = ["link.txt"]\n[task.u]\ncmd = "true"\n',
    )
    _, events = build(cfg, keep_going=True)
    by = {e.name: e for e in events}
    assert by["t"].status is Status.FAILED and "outside" in by["t"].reason
    assert by["u"].status is Status.BUILT


def test_timeout_reported(tmp_path: Path) -> None:
    cfg = project(tmp_path, '[task.t]\ncmd = "sleep 5"\ntimeout = 0.2\n')
    _, events = build(cfg)
    assert events[0].status is Status.FAILED
    assert events[0].reason == "timed out after 0.2s"


def test_independent_tasks_run_concurrently(tmp_path: Path) -> None:
    toml = "".join(f'[task.t{i}]\ncmd = "sleep 0.4"\n' for i in range(4))
    cfg = project(tmp_path, toml)
    start = time.monotonic()
    build(cfg, jobs=4)
    assert time.monotonic() - start < 1.2  # serial would take >= 1.6s


def test_never_exceeds_job_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import dagcache.scheduler as sched

    lock = threading.Lock()
    active = 0
    peak = 0
    real = sched.run_task  # type: ignore[attr-defined]

    def counting(*args: object, **kw: object) -> object:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.05)
            return real(*args, **kw)  # type: ignore[arg-type]
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(sched, "run_task", counting)
    toml = "".join(f'[task.t{i}]\ncmd = "true"\n' for i in range(10))
    build(project(tmp_path, toml), jobs=3)
    assert peak == 3


def test_critical_path_starts_first(tmp_path: Path) -> None:
    toml = """
[task.leaf]
cmd = "true"
[task.chain1]
cmd = "true"
[task.chain2]
cmd = "true"
deps = ["chain1"]
[task.chain3]
cmd = "true"
deps = ["chain2"]
"""
    _, events = build(project(tmp_path, toml), jobs=1)
    assert [e.name for e in events] == ["chain1", "chain2", "chain3", "leaf"]


def test_start_offsets_follow_dependency_order(tmp_path: Path) -> None:
    cfg = parse_config(
        """
[task.first]
cmd = "sleep 0.1"

[task.second]
cmd = "true"
deps = ["first"]
""",
        tmp_path,
    )
    report = Executor(cfg, LocalCache(tmp_path / "c"), Options(jobs=2)).run()
    first, second = report.tasks["first"], report.tasks["second"]
    assert 0 <= first.start_s < 0.1
    assert second.start_s >= first.start_s + first.duration_s
    assert second.start_s + second.duration_s <= report.wall_s
