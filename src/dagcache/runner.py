"""Running a single task's command as a subprocess."""

from __future__ import annotations

import os
import signal
import subprocess
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from dagcache.config import Task

# Variables passed through from the parent environment. Everything else a task sees
# comes from its own ``env`` table, which is part of its fingerprint; letting arbitrary
# ambient variables leak in would make results depend on state the cache cannot see.
PASSTHROUGH_ENV = ("PATH", "HOME", "LANG", "TMPDIR", "SYSTEMROOT")


@dataclass(frozen=True)
class RunResult:
    exit_code: int
    stdout: bytes
    stderr: bytes
    duration_s: float
    timed_out: bool = False

    @property
    def ok(self) -> bool:
        return self.exit_code == 0 and not self.timed_out


def task_env(task: Task, parent: Mapping[str, str]) -> dict[str, str]:
    env = {k: parent[k] for k in PASSTHROUGH_ENV if k in parent}
    env.update(task.env)
    env["DAGCACHE_TASK"] = task.name
    return env


def run_task(
    task: Task, workspace: Path, *, parent_env: Mapping[str, str] | None = None
) -> RunResult:
    """Run ``task.cmd`` with ``/bin/sh -c`` in ``workspace``.

    The command runs in its own process group so that on timeout the whole tree
    (not just the shell) is killed and no orphan keeps writing outputs.
    """
    env = task_env(task, os.environ if parent_env is None else parent_env)
    start = time.monotonic()
    proc = subprocess.Popen(
        ["/bin/sh", "-c", task.cmd],
        cwd=workspace,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    try:
        out, err = proc.communicate(timeout=task.timeout)
        timed_out = False
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        out, err = proc.communicate()
        timed_out = True
    return RunResult(
        exit_code=proc.returncode,
        stdout=out,
        stderr=err,
        duration_s=time.monotonic() - start,
        timed_out=timed_out,
    )
