"""Hermetic execution: tasks see only declared inputs and direct dependencies' outputs."""

from pathlib import Path

import pytest

from dagcache.cache import LocalCache
from dagcache.config import Config, parse_config
from dagcache.hashing import CACHE_DIR_NAME
from dagcache.scheduler import BuildReport, Executor, Options, Status


def run(cfg: Config, **opts: object) -> BuildReport:
    opts.setdefault("hermetic", True)
    return Executor(cfg, LocalCache.for_project(cfg.root), Options(**opts)).run()  # type: ignore[arg-type]


def setup(tmp_path: Path, toml: str) -> Config:
    (tmp_path / "src").mkdir()
    (tmp_path / "src/in.txt").write_text("data\n")
    (tmp_path / "undeclared.txt").write_text("sneaky\n")
    return parse_config(toml, tmp_path)


def test_strict_requires_hermetic() -> None:
    with pytest.raises(ValueError, match="hermetic"):
        Options(strict=True)


def test_declared_inputs_work_and_outputs_land_in_project(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "mkdir -p out && cp src/in.txt out/copy.txt"
inputs = ["src/in.txt"]
outputs = ["out/copy.txt"]
""")
    report = run(cfg)
    assert report.ok
    assert (tmp_path / "out/copy.txt").read_text() == "data\n"
    assert report.tasks["t"].violations == ()


def test_undeclared_read_fails_in_hermetic_mode_only(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "cat undeclared.txt > out.txt"
outputs = ["out.txt"]
""")
    assert Executor(cfg, LocalCache.for_project(tmp_path), Options()).run().ok
    report = run(cfg, use_cache=False)
    assert report.tasks["t"].status is Status.FAILED
    assert b"undeclared.txt" in report.tasks["t"].stderr


def test_task_does_not_run_in_project_root(tmp_path: Path) -> None:
    cfg = setup(tmp_path, '[task.t]\ncmd = "pwd -P"\n')
    report = run(cfg)
    cwd = Path(report.tasks["t"].stdout.decode().strip())
    assert cwd != tmp_path.resolve()
    assert CACHE_DIR_NAME in cwd.parts
    assert not cwd.exists()  # the sandbox is removed afterwards


def test_direct_dependency_outputs_are_visible(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.a]
cmd = "echo from-a > a.txt"
outputs = ["a.txt"]
[task.b]
cmd = "cat a.txt > b.txt"
outputs = ["b.txt"]
deps = ["a"]
""")
    report = run(cfg)
    assert report.ok, report.tasks
    assert (tmp_path / "b.txt").read_text() == "from-a\n"


def test_transitive_dependency_outputs_are_not_visible(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.a]
cmd = "echo from-a > a.txt"
outputs = ["a.txt"]
[task.b]
cmd = "echo b > b.txt"
outputs = ["b.txt"]
deps = ["a"]
[task.c]
cmd = "cat a.txt > c.txt"
outputs = ["c.txt"]
deps = ["b"]
""")
    report = run(cfg)
    assert report.tasks["c"].status is Status.FAILED


def test_undeclared_outputs_are_reported_and_not_copied_back(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "echo ok > out.txt; echo junk > stray.log"
outputs = ["out.txt"]
""")
    report = run(cfg)
    assert report.tasks["t"].status is Status.BUILT
    assert report.tasks["t"].violations == ("undeclared output 'stray.log'",)
    assert (tmp_path / "out.txt").exists()
    assert not (tmp_path / "stray.log").exists()


def test_strict_mode_fails_on_violations_and_caches_nothing(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "echo ok > out.txt; rm src/in.txt; echo new > src/in.txt"
inputs = ["src/in.txt"]
outputs = ["out.txt"]
""")
    report = run(cfg, strict=True)
    r = report.tasks["t"]
    assert r.status is Status.FAILED
    assert r.reason == "hermeticity violations: modified input 'src/in.txt'"
    assert (tmp_path / "src/in.txt").read_text() == "data\n"  # project copy untouched
    assert LocalCache.for_project(tmp_path).ac.fingerprints() == []


def test_hermetic_and_plain_builds_share_cache_entries(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "cp src/in.txt out.txt"
inputs = ["src/in.txt"]
outputs = ["out.txt"]
""")
    assert run(cfg).tasks["t"].status is Status.BUILT
    (tmp_path / "out.txt").unlink()
    plain = Executor(cfg, LocalCache.for_project(tmp_path), Options()).run()
    assert plain.tasks["t"].status is Status.CACHED
    assert (tmp_path / "out.txt").read_text() == "data\n"


def test_missing_output_in_sandbox_fails(tmp_path: Path) -> None:
    cfg = setup(tmp_path, '[task.t]\ncmd = "true"\noutputs = ["out.txt"]\n')
    (tmp_path / "out.txt").write_text("stale copy in the project root")
    report = run(cfg)
    assert report.tasks["t"].status is Status.FAILED
    assert "out.txt" in report.tasks["t"].reason


def test_verify_requires_hermetic() -> None:
    with pytest.raises(ValueError, match="hermetic"):
        Options(verify=True)


def test_verify_passes_deterministic_tasks_and_stores_them(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "echo run >> ../../../runs; sort src/in.txt > out.txt"
inputs = ["src/in.txt"]
outputs = ["out.txt"]
""")
    report = run(cfg, verify=True)
    assert report.tasks["t"].status is Status.BUILT
    # Two runs happened (one per sandbox), from sandboxes three levels below the root.
    assert (tmp_path / "runs").read_text() == "run\nrun\n"
    assert run(cfg).tasks["t"].status is Status.CACHED


def test_verify_ignores_existing_cache_entries(tmp_path: Path) -> None:
    cfg = setup(tmp_path, '[task.t]\ncmd = "echo x > out.txt"\noutputs = ["out.txt"]\n')
    run(cfg)
    assert run(cfg, verify=True).tasks["t"].status is Status.BUILT


def test_verify_catches_nondeterministic_outputs(tmp_path: Path) -> None:
    # Each sandbox has a unique path, so embedding $PWD makes the output differ.
    cfg = setup(tmp_path, """
[task.t]
cmd = "echo stable > a.txt; pwd > b.txt"
outputs = ["a.txt", "b.txt"]
""")
    report = run(cfg, verify=True)
    r = report.tasks["t"]
    assert r.status is Status.FAILED
    assert r.reason == "non-deterministic outputs: ['b.txt']"
    assert LocalCache.for_project(tmp_path).ac.fingerprints() == []


def test_verify_catches_outputs_present_in_only_one_run(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "F=../../../flag; mkdir out; [ -e $F ] && echo y > out/x.txt; touch $F; echo a > out/a.txt"
outputs = ["out"]
""")
    report = run(cfg, verify=True)
    assert report.tasks["t"].reason == "non-deterministic outputs: ['out/x.txt']"


def test_verify_reports_flaky_second_run(tmp_path: Path) -> None:
    cfg = setup(tmp_path, """
[task.t]
cmd = "if [ -e ../../../flag ]; then exit 7; fi; touch ../../../flag"
""")
    report = run(cfg, verify=True)
    expected = "non-deterministic outputs: ['<second run failed: exit code 7>']"
    assert report.tasks["t"].reason == expected
