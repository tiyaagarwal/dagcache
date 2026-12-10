"""End-to-end incremental builds: real commands, real files, real on-disk cache."""

from pathlib import Path

from dagcache.cache import LocalCache
from dagcache.config import Config, parse_config
from dagcache.scheduler import BuildReport, Executor, Options, Status

PIPELINE = """
[task.gen]
cmd = "echo run >> .runs-gen; tr a-z A-Z < src/words.txt > build/upper.txt"
inputs = ["src/words.txt"]
outputs = ["build/upper.txt"]

[task.count]
cmd = "echo run >> .runs-count; wc -l < build/upper.txt | tr -d ' ' > build/count.txt"
inputs = ["build/upper.txt"]
outputs = ["build/count.txt"]
deps = ["gen"]

[task.other]
cmd = "echo run >> .runs-other; echo \\"$GREETING\\" > build/other.txt"
inputs = ["src/other.txt"]
outputs = ["build/other.txt"]
env = { GREETING = "hello" }

[task.all]
cmd = "echo run >> .runs-all; cat build/count.txt build/other.txt > build/all.txt"
inputs = ["build/count.txt", "build/other.txt"]
outputs = ["build/all.txt"]
deps = ["count", "other"]
"""


def setup(tmp_path: Path, toml: str = PIPELINE) -> Config:
    (tmp_path / "src").mkdir()
    (tmp_path / "build").mkdir()
    (tmp_path / "src/words.txt").write_text("alpha\nbeta\n")
    (tmp_path / "src/other.txt").write_text("x\n")
    return parse_config(toml, tmp_path)


def build(cfg: Config, **opts: object) -> BuildReport:
    report = Executor(cfg, LocalCache.for_project(cfg.root), Options(**opts)).run()  # type: ignore[arg-type]
    assert report.ok, report.tasks
    return report


def runs(root: Path, task: str) -> int:
    p = root / f".runs-{task}"
    return len(p.read_text().split()) if p.exists() else 0


def test_cold_then_warm_build(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    first = build(cfg)
    assert first.names(Status.BUILT) == ["all", "count", "gen", "other"]
    assert (tmp_path / "build/all.txt").read_text() == "2\nhello\n"
    second = build(cfg)
    assert second.names(Status.CACHED) == ["all", "count", "gen", "other"]
    assert all(runs(tmp_path, t) == 1 for t in ("gen", "count", "other", "all"))


def test_input_change_rebuilds_exactly_the_transitive_dependents(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/words.txt").write_text("alpha\nbeta\ngamma\n")
    report = build(cfg)
    assert report.names(Status.BUILT) == ["all", "count", "gen"]
    assert report.names(Status.CACHED) == ["other"]
    assert (tmp_path / "build/all.txt").read_text() == "3\nhello\n"


def test_reverting_an_input_hits_the_earlier_cache_entry(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/words.txt").write_text("changed\n")
    build(cfg)
    (tmp_path / "src/words.txt").write_text("alpha\nbeta\n")
    report = build(cfg)
    assert report.names(Status.CACHED) == ["all", "count", "gen", "other"]
    assert (tmp_path / "build/all.txt").read_text() == "2\nhello\n"


def test_same_output_from_different_input_cuts_off_downstream(tmp_path: Path) -> None:
    # Changing words.txt but keeping the line count re-runs gen, and count re-runs
    # because its input changed, but count's output is identical...
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "src/words.txt").write_text("gamma\ndelta\n")
    report = build(cfg)
    assert report.names(Status.BUILT) == ["all", "count", "gen"]
    # ...however "all" still has a new fingerprint, because dep fingerprints are part of
    # its Merkle hash. This documents that dagcache does not (yet) do early cutoff.
    assert runs(tmp_path, "all") == 2


def test_deleted_outputs_are_restored_from_cache_without_running(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    for f in (tmp_path / "build").iterdir():
        f.unlink()
    report = build(cfg)
    assert report.names(Status.CACHED) == ["all", "count", "gen", "other"]
    assert (tmp_path / "build/all.txt").read_text() == "2\nhello\n"
    assert runs(tmp_path, "gen") == 1


def test_tampered_output_is_overwritten_on_cache_hit(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    (tmp_path / "build/upper.txt").write_text("tampered\n")
    build(cfg)
    assert (tmp_path / "build/upper.txt").read_text() == "ALPHA\nBETA\n"


def test_env_change_invalidates_only_that_task_and_dependents(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    cfg2 = parse_config(PIPELINE.replace('"hello"', '"bonjour"'), tmp_path)
    report = build(cfg2)
    assert report.names(Status.BUILT) == ["all", "other"]
    assert (tmp_path / "build/all.txt").read_text() == "2\nbonjour\n"


def test_no_cache_option_reruns_everything(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    report = build(cfg, use_cache=False)
    assert report.names(Status.BUILT) == ["all", "count", "gen", "other"]
    # A no-cache build still stores, so the next normal build is warm.
    assert build(cfg).names(Status.CACHED) == ["all", "count", "gen", "other"]


def test_cached_stdout_is_replayed(tmp_path: Path) -> None:
    cfg = parse_config('[task.t]\ncmd = "echo hello"\n', tmp_path)
    build(cfg)
    report = build(cfg)
    assert report.tasks["t"].status is Status.CACHED
    assert report.tasks["t"].stdout == b"hello\n"


def test_corrupt_cache_blob_causes_rebuild_not_failure(tmp_path: Path) -> None:
    cfg = setup(tmp_path)
    build(cfg)
    cache = LocalCache.for_project(tmp_path)
    for digest in cache.cas.digests():
        path = cache.cas.path_for(digest)
        path.chmod(0o644)
        path.write_bytes(b"garbage")
    report = build(cfg)
    assert report.ok
    assert (tmp_path / "build/all.txt").read_text() == "2\nhello\n"
    assert report.names(Status.BUILT)


def test_identical_actions_share_one_cache_entry(tmp_path: Path) -> None:
    # The task name is deliberately not part of the fingerprint: two tasks with the same
    # command, env, inputs and outputs are the same action, so the second is a hit.
    toml = '[task.a]\ncmd = "echo hi > o.txt"\noutputs = ["o.txt"]\n' \
           '[task.b]\ncmd = "echo hi > o.txt"\noutputs = ["o.txt"]\n'
    report = build(parse_config(toml, tmp_path), jobs=1)
    assert report.tasks["a"].status is Status.BUILT
    assert report.tasks["b"].status is Status.CACHED
    assert report.tasks["a"].fingerprint == report.tasks["b"].fingerprint
