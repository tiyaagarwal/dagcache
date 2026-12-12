"""CLI integration tests: real config files, real commands, real on-disk cache."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from dagcache.cli import main

CONFIG = """
[task.gen]
cmd = "tr a-z A-Z < src/a.txt > build/a.txt"
inputs = ["src/a.txt"]
outputs = ["build/a.txt"]

[task.use]
cmd = "cat build/a.txt build/a.txt > build/b.txt"
inputs = ["build/a.txt"]
outputs = ["build/b.txt"]
deps = ["gen"]

[task.solo]
cmd = "echo solo > build/c.txt"
outputs = ["build/c.txt"]
"""

Cap = pytest.CaptureFixture[str]


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / "src").mkdir()
    (tmp_path / "build").mkdir()
    (tmp_path / "src/a.txt").write_text("hi\n")
    (tmp_path / "dagcache.toml").write_text(CONFIG)
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_run_then_rerun_is_cached(project: Path, capsys: Cap) -> None:
    assert main(["run", "-j", "2"]) == 0
    out = capsys.readouterr()
    assert "OK: 3 built" in out.out
    assert "[built] gen" in out.err
    assert (project / "build/b.txt").read_text() == "HI\nHI\n"
    assert main(["run", "-q"]) == 0
    out = capsys.readouterr()
    assert "OK: 3 cached" in out.out and "cache hit rate 100%" in out.out
    assert out.err == ""


def test_run_targets_only_builds_closure(project: Path, capsys: Cap) -> None:
    assert main(["run", "-q", "use"]) == 0
    assert "2 built" in capsys.readouterr().out
    assert not (project / "build/c.txt").exists()


def test_config_found_from_subdirectory(
    project: Path, capsys: Cap, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(project / "src")
    assert main(["run", "-q", "solo"]) == 0
    assert (project / "build/c.txt").exists()


def test_failure_reports_output_and_exit_code(project: Path, capsys: Cap) -> None:
    (project / "dagcache.toml").write_text(
        CONFIG.replace('echo solo > build/c.txt', 'echo oops >&2; exit 3')
    )
    assert main(["run", "-q", "-k"]) == 1
    out = capsys.readouterr()
    assert "--- solo failed: exit code 3" in out.err and "oops" in out.err
    assert out.out.splitlines()[-1].startswith("FAILED: 2 built, 1 failed")


def test_events_to_stdout_are_pure_json(project: Path, capsys: Cap) -> None:
    assert main(["run", "--events", "-"]) == 0
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert sorted(e["task"] for e in events if e["event"] == "task") == ["gen", "solo", "use"]
    assert events[-1]["event"] == "summary" and events[-1]["counts"]["built"] == 3


def test_events_to_file(project: Path, capsys: Cap) -> None:
    assert main(["run", "-q", "--events", "log.jsonl"]) == 0
    lines = (project / "log.jsonl").read_text().splitlines()
    assert len(lines) == 4 and json.loads(lines[-1])["ok"] is True


def test_hermetic_flags(project: Path, capsys: Cap) -> None:
    assert main(["run", "-q", "--verify"]) == 0
    assert "3 built" in capsys.readouterr().out
    (project / "dagcache.toml").write_text(CONFIG.replace("echo solo", "date +%N"))
    assert main(["run", "-q", "--verify", "solo"]) == 1
    assert "non-deterministic outputs" in capsys.readouterr().err


def test_graph_formats(project: Path, capsys: Cap) -> None:
    assert main(["graph"]) == 0
    assert '"gen" -> "use";' in capsys.readouterr().out
    assert main(["graph", "--format", "mermaid", "use"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("flowchart LR") and "solo" not in out


def test_explain_before_and_after_build(project: Path, capsys: Cap) -> None:
    assert main(["explain", "--check"]) == 1
    assert "gen: will run\n  - no previous build recorded" in capsys.readouterr().out
    main(["run", "-q"])
    capsys.readouterr()
    assert main(["explain", "--check"]) == 0
    assert capsys.readouterr().out == "gen: up to date\nsolo: up to date\nuse: up to date\n"
    (project / "src/a.txt").write_text("bye\n")
    assert main(["explain"]) == 0
    out = capsys.readouterr().out
    assert "gen: will run\n  - input changed: src/a.txt" in out
    assert "use: will run\n  - dependency will re-run: gen" in out


def test_clean_cache_and_outputs(project: Path, capsys: Cap) -> None:
    main(["run", "-q"])
    capsys.readouterr()
    assert main(["clean"]) == 0
    assert "bytes)" in capsys.readouterr().out
    assert not (project / ".dagcache").exists()
    assert (project / "build/a.txt").exists()
    assert main(["clean", "--outputs", "use"]) == 0
    assert "and 1 output file(s)" in capsys.readouterr().out
    assert not (project / "build/b.txt").exists() and (project / "build/a.txt").exists()


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["run", "nope"], "unknown task(s): nope"),
        (["run", "-j", "0"], "jobs must be >= 1"),
        (["-c", "missing.toml", "graph"], "cannot read"),
    ],
)
def test_usage_errors_exit_2(project: Path, capsys: Cap, argv: list[str], message: str) -> None:
    assert main(argv) == 2
    assert message in capsys.readouterr().err


def test_cycle_and_missing_config_exit_2(
    tmp_path: Path, capsys: Cap, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    assert main(["graph"]) == 2
    assert "no dagcache.toml found" in capsys.readouterr().err
    (tmp_path / "dagcache.toml").write_text(
        '[task.a]\ncmd = "true"\ndeps = ["b"]\n[task.b]\ncmd = "true"\ndeps = ["a"]\n'
    )
    assert main(["graph"]) == 2
    assert "dependency cycle: a -> b -> a" in capsys.readouterr().err


def test_python_dash_m_entry_point(project: Path) -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "dagcache", "run", "-q", "solo"],
        capture_output=True, text=True, check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "OK: 1 built" in proc.stdout


def test_run_timings_and_profile(project: Path, capsys: Cap) -> None:
    assert main(["run", "-q", "--timings", "--profile", "trace.json"]) == 0
    out = capsys.readouterr().out
    assert "critical path" in out and "gen -> use" in out and "parallelism" in out
    trace = json.loads((project / "trace.json").read_text())
    names = {e["name"] for e in trace["traceEvents"] if e["ph"] == "X"}
    assert names == {"gen", "use", "solo"}
