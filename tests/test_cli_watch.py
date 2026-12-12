"""run --watch end to end: real edits, config reloads, bad configs."""

import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from dagcache.cli import main

CONFIG = """
[task.up]
cmd = "tr a-z A-Z < in.txt > out.txt"
inputs = ["in.txt"]
outputs = ["out.txt"]
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / "in.txt").write_text("one\n")
    (tmp_path / "dagcache.toml").write_text(CONFIG)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def start(builds: int) -> tuple[threading.Thread, list[int]]:
    result: list[int] = []
    t = threading.Thread(target=lambda: result.append(main(
        ["run", "-q", "--watch", "--interval", "0.02", "--max-builds", str(builds)]
    )))
    t.start()
    return t, result


def wait_for(cond: Callable[[], bool], timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.02)


def test_edit_rebuilds(project: Path, capsys: pytest.CaptureFixture[str]) -> None:
    t, result = start(2)
    wait_for(lambda: (project / "out.txt").exists())
    time.sleep(0.1)
    (project / "in.txt").write_text("two, longer\n")
    t.join(timeout=10)
    assert result == [0]
    assert (project / "out.txt").read_text() == "TWO, LONGER\n"
    err = capsys.readouterr().err
    assert "change detected: in.txt" in err


def test_config_change_is_reloaded_and_bad_config_kept(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    t, result = start(3)
    wait_for(lambda: (project / "out.txt").exists())
    time.sleep(0.1)
    (project / "dagcache.toml").write_text("[task.broken\n")
    wait_for(lambda: "keeping the previous config" in capsys.readouterr().err)
    (project / "dagcache.toml").write_text(CONFIG.replace("a-z A-Z", "a-z a-z") + "\n")
    t.join(timeout=10)
    assert result == [0]
    assert (project / "out.txt").read_text() == "one\n"


def test_watch_and_since_conflict(project: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", "--watch", "--since", "HEAD"]) == 2
    assert "--since" in capsys.readouterr().err
