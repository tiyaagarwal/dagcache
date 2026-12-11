"""``explain``: predicting which tasks re-run, and why, without running anything."""

import json
import shutil
from pathlib import Path

from dagcache.cache import LocalCache
from dagcache.config import Config, parse_config
from dagcache.explain import History, Snapshot, diff, explain
from dagcache.scheduler import Executor, Options

PIPELINE = """
[task.gen]
cmd = "tr a-z A-Z < src/a.txt > build/a.txt"
inputs = ["src/a.txt"]
outputs = ["build/a.txt"]

[task.use]
cmd = "cat build/a.txt > build/b.txt"
inputs = ["build/a.txt"]
outputs = ["build/b.txt"]
deps = ["gen"]

[task.solo]
cmd = "echo \\"$X\\" > build/c.txt"
outputs = ["build/c.txt"]
env = { X = "1" }
"""


def setup(tmp_path: Path, toml: str = PIPELINE) -> Config:
    (tmp_path / "src").mkdir()
    (tmp_path / "build").mkdir()
    (tmp_path / "src/a.txt").write_text("hi\n")
    return parse_config(toml, tmp_path)


def build(cfg: Config) -> None:
    root = cfg.root
    ex = Executor(cfg, LocalCache.for_project(root), Options(jobs=2),
                  history=History(root / ".dagcache/history"))
    assert ex.run().ok


def why(cfg: Config) -> dict[str, tuple[str, ...]]:
    root = cfg.root
    res = explain(cfg, LocalCache.for_project(root), History(root / ".dagcache/history"))
    return {n: e.reasons for n, e in res.items()}


def test_never_built(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    assert why(cfg)["gen"] == ("no previous build recorded",)


def test_everything_fresh_after_build(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    assert why(cfg) == {"gen": (), "use": (), "solo": ()}


def test_input_change_propagates_through_dependency(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/a.txt").write_text("changed\n")
    r = why(cfg)
    assert r["gen"] == ("input changed: src/a.txt",)
    assert r["use"] == ("dependency will re-run: gen",)
    assert r["solo"] == ()


def test_env_and_command_changes(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    edited = PIPELINE.replace('X = "1"', 'X = "2", Y = "3"').replace("cat build", "cat  build")
    r = why(parse_config(edited, tmp_path))
    assert r["solo"] == ("env changed: X", "env added: Y")
    assert r["use"] == ("command changed",)


def test_new_and_removed_inputs(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/b.txt").write_text("new\n")
    r = why(parse_config(PIPELINE.replace('["src/a.txt"]', '["src/b.txt"]'), tmp_path))
    assert r["gen"] == ("input removed: src/a.txt", "input added: src/b.txt")


def test_cleaned_cache_is_reported(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    shutil.rmtree(tmp_path / ".dagcache/ac")
    assert why(cfg)["solo"] == ("cache entry missing (evicted or cleaned)",)


def test_reverting_to_a_cached_state_is_fresh(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/a.txt").write_text("other\n")
    build(cfg)
    (tmp_path / "src/a.txt").write_text("hi\n")
    assert why(cfg)["gen"] == ()


def test_explain_restricted_to_targets(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    res = explain(cfg, LocalCache.for_project(tmp_path), History(tmp_path / "h"), ["use"])
    assert sorted(res) == ["gen", "use"]


def test_history_ignores_corrupt_and_mismatched_records(tmp_path: Path) -> None:
    h = History(tmp_path)
    snap = Snapshot("f" * 64, "c", {}, (), {}, {})
    h.save("a", snap)
    assert h.load("a") == snap
    h._path("a").write_text("{not json")
    assert h.load("a") is None
    h._path("b").write_text(json.dumps({"task": "other", **snap.to_json()}))
    assert h.load("b") is None
    h._path("c").write_text(json.dumps({"task": "c", **snap.to_json(), "env": {"k": 1}}))
    assert h.load("c") is None
    assert h.load("missing") is None


def test_diff_orders_fundamental_changes_first() -> None:
    a = Snapshot("1", "x", {"K": "1"}, ("o",), {"i": "d1"}, {"dep": "f1"})
    b = Snapshot("2", "y", {"K": "1"}, ("o", "p"), {"i": "d2"}, {"dep": "f2"})
    assert diff(a, b) == [
        "command changed", "declared outputs changed",
        "input changed: i", "dependency changed: dep",
    ]
