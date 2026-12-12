"""Watch mode: debounced polling with a fake clock, and a real file-edit round trip."""

import threading
import time
from pathlib import Path

from dagcache.config import parse_config
from dagcache.watch import Signature, Watcher, diff, watched_files

CONFIG = """
[task.gen]
cmd = "cp src/a.txt out/a.txt"
inputs = ["src"]
outputs = ["out/a.txt"]

[task.use]
cmd = "cat out/a.txt > out/b.txt"
inputs = ["out/a.txt", "extra.txt"]
outputs = ["out/b.txt"]
deps = ["gen"]
"""


def project(tmp_path: Path) -> Path:
    (tmp_path / "src").mkdir()
    (tmp_path / "out").mkdir()
    (tmp_path / "src/a.txt").write_text("a")
    (tmp_path / "out/a.txt").write_text("old")
    (tmp_path / "extra.txt").write_text("e")
    (tmp_path / "dagcache.toml").write_text(CONFIG)
    return tmp_path


def test_watched_files_skip_outputs_and_include_config(tmp_path: Path) -> None:
    root = project(tmp_path)
    cfg = parse_config(CONFIG, root)
    sig = watched_files(cfg, root / "dagcache.toml")
    assert set(sig) == {"src/a.txt", "extra.txt", "<config:dagcache.toml>"}
    assert set(watched_files(cfg, root / "dagcache.toml", ["gen"])) == {
        "src/a.txt", "<config:dagcache.toml>",
    }
    assert "<config:gone.toml>" not in watched_files(cfg, root / "gone.toml")


def test_diff() -> None:
    assert diff({"a": (1, 1), "b": (1, 1)}, {"a": (2, 1), "c": (1, 1)}) == ["a", "b", "c"]
    assert diff({"a": (1, 1)}, {"a": (1, 1)}) == []


class Script:
    """Feeds a scripted sequence of snapshots; repeats the last one forever."""

    def __init__(self, *sigs: Signature) -> None:
        self.sigs = list(sigs)
        self.sleeps: list[float] = []

    def snapshot(self) -> Signature:
        return self.sigs.pop(0) if len(self.sigs) > 1 else self.sigs[0]

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)


A1, A2, A3 = {"a": (1, 1)}, {"a": (2, 1)}, {"a": (3, 1)}


def run(script: Script, max_builds: int) -> list[list[str]]:
    builds: list[list[str]] = []
    w = Watcher(script.snapshot, builds.append, interval_s=1.0, debounce_s=0.1,
                sleep=script.sleep)
    assert w.run(max_builds=max_builds) == max_builds
    return builds


def test_initial_build_then_one_per_change() -> None:
    builds = run(Script(A1, A1, A1, A2, A2, A2, A3), max_builds=3)
    assert builds == [[], ["a"], ["a"]]


def test_burst_of_changes_is_debounced_into_one_build() -> None:
    # Change seen, then it keeps changing during debounce, then settles.
    s = Script(A1, A2, A3, {"a": (4, 1)}, {"a": (4, 1)}, {"b": (1, 1)})
    builds = run(s, max_builds=2)
    assert builds == [[], ["a"]]
    assert s.sleeps.count(0.1) == 3  # debounced three times before settling


def test_change_reverted_during_debounce_builds_nothing() -> None:
    s = Script(A1, A2, A1, A1, A1, A1, A3)
    builds = run(s, max_builds=2)
    assert builds == [[], ["a"]]  # only the later, real change builds
    assert s.sleeps.count(1.0) >= 2


def test_real_edit_triggers_rebuild(tmp_path: Path) -> None:
    root = project(tmp_path)
    cfg = parse_config(CONFIG, root)
    builds: list[list[str]] = []
    w = Watcher(lambda: watched_files(cfg, root / "dagcache.toml"), builds.append,
                interval_s=0.02, debounce_s=0.02)
    t = threading.Thread(target=w.run, kwargs={"max_builds": 2})
    t.start()
    time.sleep(0.2)
    (root / "out/a.txt").write_text("outputs are ignored")
    time.sleep(0.2)
    (root / "extra.txt").write_text("edited, now longer")
    t.join(timeout=10)
    assert not t.is_alive()
    assert builds == [[], ["extra.txt"]]
