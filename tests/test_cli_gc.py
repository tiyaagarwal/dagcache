"""CLI gc and stats against a real project cache and a server root."""

import json
import os
import re
from pathlib import Path

import pytest

from dagcache.cli import main

CONFIG = """
[task.a]
cmd = "head -c 2000 /dev/zero > a.bin"
outputs = ["a.bin"]

[task.b]
cmd = "head -c 3000 /dev/zero | tr '\\\\0' x > b.bin"
outputs = ["b.bin"]
"""

Cap = pytest.CaptureFixture[str]


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / "dagcache.toml").write_text(CONFIG)
    monkeypatch.chdir(tmp_path)
    assert main(["run", "-q", "-j", "1"]) == 0
    return tmp_path


def age_action(project: Path, task_output_size: int, seconds: float) -> None:
    """Backdate the last use of the action whose output has the given size."""
    for manifest in (project / ".dagcache/ac").glob("*/*.json"):
        doc = json.loads(manifest.read_text())
        if doc["outputs"][0]["size"] == task_output_size:
            t = manifest.stat().st_mtime - seconds
            os.utime(manifest, (t, t))
            return
    raise AssertionError("action not found")


def test_stats(project: Path, capsys: Cap) -> None:
    capsys.readouterr()
    assert main(["stats", "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["actions"] == 2 and doc["bytes"] >= 5000
    assert main(["stats"]) == 0
    assert "2 action(s)" in capsys.readouterr().out


def test_gc_max_age(project: Path, capsys: Cap) -> None:
    age_action(project, 2000, 10 * 86400)
    capsys.readouterr()
    assert main(["gc", "--max-age", "7d", "--grace", "0"]) == 0
    assert "removed 1 of 2 action(s)" in capsys.readouterr().out
    main(["run", "-q"])
    assert "1 built, 1 cached" in capsys.readouterr().out


def test_gc_max_size_dry_run_then_real(project: Path, capsys: Cap) -> None:
    age_action(project, 3000, 60)  # b is least recently used
    capsys.readouterr()
    assert main(["gc", "--max-size", "2500", "-n", "--grace", "0"]) == 0
    assert "would remove 1 of 2" in capsys.readouterr().out
    assert main(["gc", "--max-size", "2500", "--grace", "0"]) == 0
    capsys.readouterr()
    main(["run", "-q"])
    out = capsys.readouterr().out
    assert re.search(r"^b\s+built", out, re.M) and re.search(r"^a\s+cached", out, re.M)


def test_gc_needs_a_limit(project: Path, capsys: Cap) -> None:
    assert main(["gc"]) == 2
    assert main(["gc", "--max-size", "lots"]) == 2
    assert main(["gc", "--orphans-only"]) == 0


def test_gc_on_server_dir(tmp_path: Path, capsys: Cap) -> None:
    assert main(["gc", "--dir", str(tmp_path / "srv"), "--max-size", "1G"]) == 0
    assert "removed 0 of 0" in capsys.readouterr().out
