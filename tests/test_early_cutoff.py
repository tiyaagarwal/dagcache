"""Early cutoff: identical outputs from a re-run dependency stop invalidation."""

from pathlib import Path

import pytest

from dagcache.cache import LocalCache
from dagcache.cli import main
from dagcache.config import parse_config
from dagcache.explain import History, explain
from dagcache.scheduler import BuildReport, Executor, Options, Status

CONFIG = """
[task.norm]
cmd = "sort in.txt > norm.txt"
inputs = ["in.txt"]
outputs = ["norm.txt"]

[task.count]
cmd = "wc -l < norm.txt | tr -d ' ' > count.txt"
inputs = ["norm.txt"]
outputs = ["count.txt"]
deps = ["norm"]

[task.report]
cmd = "echo lines: $(cat count.txt) > report.txt"
inputs = ["count.txt"]
outputs = ["report.txt"]
deps = ["count"]
"""


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "in.txt").write_text("b\na\nc\n")
    return tmp_path


def build(root: Path, cutoff: bool) -> BuildReport:
    cfg = parse_config(CONFIG, root)
    cache = LocalCache.for_project(root)
    history = History(root / ".dagcache/history")
    return Executor(cfg, cache, Options(jobs=1, early_cutoff=cutoff), history=history).run()


@pytest.mark.parametrize("cutoff", [False, True])
def test_reordered_input(root: Path, cutoff: bool) -> None:
    assert build(root, cutoff).names(Status.BUILT) == ["count", "norm", "report"]
    (root / "in.txt").write_text("c\nb\na\n")  # same lines, different order
    r = build(root, cutoff)
    if cutoff:
        assert r.names(Status.BUILT) == ["norm"]
        assert r.names(Status.CACHED) == ["count", "report"]
    else:
        assert r.names(Status.BUILT) == ["count", "norm", "report"]


def test_cutoff_stops_mid_chain(root: Path) -> None:
    build(root, True)
    (root / "in.txt").write_text("x\ny\nz\n")  # norm and count's *input* change...
    r = build(root, True)
    # ...but count's output (3 lines) is identical, so report is not re-run.
    assert r.names(Status.BUILT) == ["count", "norm"]
    assert r.names(Status.CACHED) == ["report"]
    assert (root / "report.txt").read_text() == "lines: 3\n"


def test_real_change_still_propagates(root: Path) -> None:
    build(root, True)
    (root / "in.txt").write_text("a\nb\nc\nd\n")
    r = build(root, True)
    assert r.names(Status.BUILT) == ["count", "norm", "report"]
    assert (root / "report.txt").read_text() == "lines: 4\n"


def test_explain_agrees_with_cutoff_builds(root: Path) -> None:
    build(root, True)
    (root / "in.txt").write_text("c\nb\na\n")
    build(root, True)
    cfg = parse_config(CONFIG, root)
    result = explain(cfg, LocalCache.for_project(root), History(root / ".dagcache/history"),
                     early_cutoff=True)
    assert all(e.cached for e in result.values())
    assert build(root, True).names(Status.CACHED) == ["count", "norm", "report"]


def test_cli_flag(root: Path, monkeypatch: pytest.MonkeyPatch,
                  capsys: pytest.CaptureFixture[str]) -> None:
    (root / "dagcache.toml").write_text(CONFIG)
    monkeypatch.chdir(root)
    assert main(["run", "-q", "--early-cutoff"]) == 0
    (root / "in.txt").write_text("a\nc\nb\n")
    capsys.readouterr()
    assert main(["run", "-q", "--early-cutoff"]) == 0
    assert "1 built, 2 cached" in capsys.readouterr().out
    assert main(["explain", "--check", "--early-cutoff"]) == 0
