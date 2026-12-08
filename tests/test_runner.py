import time
from pathlib import Path

from dagcache.config import Task
from dagcache.runner import run_task, task_env


def make(
    cmd: str, *, env: tuple[tuple[str, str], ...] = (), timeout: float | None = None
) -> Task:
    return Task(name="t", cmd=cmd, env=env, timeout=timeout)


def test_captures_stdout_stderr_and_exit_code(tmp_path: Path) -> None:
    r = run_task(make("echo out; echo err >&2; exit 3"), tmp_path)
    assert (r.stdout, r.stderr, r.exit_code) == (b"out\n", b"err\n", 3)
    assert not r.ok and not r.timed_out
    assert r.duration_s >= 0


def test_runs_in_workspace(tmp_path: Path) -> None:
    r = run_task(make("pwd -P; echo hi > made.txt"), tmp_path)
    assert r.ok
    assert r.stdout.decode().strip() == str(tmp_path.resolve())
    assert (tmp_path / "made.txt").read_text() == "hi\n"


def test_env_is_filtered_and_task_env_applied(tmp_path: Path) -> None:
    task = make('echo "$FOO|$SECRET|$DAGCACHE_TASK"', env=(("FOO", "bar"),))
    r = run_task(task, tmp_path, parent_env={"PATH": "/usr/bin:/bin", "SECRET": "leak"})
    assert r.stdout == b"bar||t\n"


def test_task_env_overrides_passthrough() -> None:
    task = make("true", env=(("PATH", "/custom"),))
    env = task_env(task, {"PATH": "/usr/bin", "HOME": "/h", "OTHER": "x"})
    assert env == {"PATH": "/custom", "HOME": "/h", "DAGCACHE_TASK": "t"}


def test_stdin_is_closed(tmp_path: Path) -> None:
    r = run_task(make("cat"), tmp_path)
    assert r.ok and r.stdout == b""


def test_timeout_kills_the_whole_process_group(tmp_path: Path) -> None:
    # The background child would write the marker after 2s if it survived the kill.
    cmd = "(sleep 2; echo late > marker) & sleep 30"
    start = time.monotonic()
    r = run_task(make(cmd, timeout=0.3), tmp_path)
    assert r.timed_out and not r.ok
    assert time.monotonic() - start < 5
    time.sleep(2.5)
    assert not (tmp_path / "marker").exists()


def test_large_output_does_not_deadlock(tmp_path: Path) -> None:
    r = run_task(make("head -c 3000000 /dev/zero; head -c 3000000 /dev/zero >&2"), tmp_path)
    assert r.ok
    assert len(r.stdout) == len(r.stderr) == 3_000_000
