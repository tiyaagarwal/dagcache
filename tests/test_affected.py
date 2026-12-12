"""affected: changed paths -> directly affected tasks -> transitive dependents."""

import json
import subprocess
from pathlib import Path

import pytest

from dagcache.affected import GitError, affected_since, affected_tasks, changed_files
from dagcache.cli import main
from dagcache.config import Config, parse_config

CONFIG = """
[task.parse]
cmd = "true"
inputs = ["src/**/*.py"]
outputs = ["build/ast"]

[task.lint]
cmd = "true"
inputs = ["src", "ruff.toml"]

[task.docs]
cmd = "true"
inputs = ["docs/*.md"]
outputs = ["site/index.html"]

[task.bundle]
cmd = "true"
inputs = ["build/ast"]
deps = ["parse"]

[task.release]
cmd = "true"
deps = ["bundle", "docs"]
"""


def cfg(root: Path = Path("/p")) -> Config:
    return parse_config(CONFIG, root)


def test_direct_and_transitive() -> None:
    a = affected_tasks(cfg(), ["src/pkg/mod.py"])
    assert a.tasks == ["lint", "parse", "bundle", "release"]
    assert a.direct == {"lint": ["src/pkg/mod.py"], "parse": ["src/pkg/mod.py"]}
    assert not a.config_changed


def test_unrelated_change_affects_nothing() -> None:
    assert affected_tasks(cfg(), ["README.md", "src/notes.txt"]).tasks == ["lint"]
    assert affected_tasks(cfg(), ["README.md"]).tasks == []
    assert affected_tasks(cfg(), []).tasks == []


def test_leaf_change_only_reaches_its_dependents() -> None:
    assert affected_tasks(cfg(), ["docs/guide.md"]).tasks == ["docs", "release"]


def test_config_change_affects_everything() -> None:
    a = affected_tasks(cfg(), ["dagcache.toml"])
    assert a.config_changed and set(a.tasks) == set(cfg().tasks)


def git(root: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c",
         "commit.gpgsign=false", *args],
        cwd=root, check=True, capture_output=True,
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    for rel, text in {
        "dagcache.toml": CONFIG, "src/a.py": "a", "src/b.py": "b", "docs/x.md": "x",
        "ruff.toml": "", ".gitignore": "build/\n",
    }.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    git(root, "init", "-q", "-b", "main")
    git(root, "add", "-A")
    git(root, "commit", "-qm", "base")
    return root


def test_clean_tree_has_no_changes(repo: Path) -> None:
    assert changed_files(repo, "HEAD") == set()


def test_all_kinds_of_change(repo: Path) -> None:
    (repo / "src/a.py").write_text("changed")  # unstaged
    (repo / "docs/new.md").write_text("n")  # untracked
    (repo / "ruff.toml").write_text("x")
    git(repo, "add", "ruff.toml")  # staged
    (repo / "src/b.py").unlink()  # deleted
    (repo / "build").mkdir()
    (repo / "build/ignored").write_text("i")  # ignored
    assert changed_files(repo, "HEAD") == {
        "src/a.py", "docs/new.md", "ruff.toml", "src/b.py",
    }


def test_committed_changes_since_older_revision(repo: Path) -> None:
    git(repo, "checkout", "-qb", "feature")
    (repo / "docs/x.md").write_text("edited")
    git(repo, "commit", "-qam", "edit docs")
    assert changed_files(repo, "main") == {"docs/x.md"}
    assert affected_since(cfg(repo), "main").tasks == ["docs", "release"]


def test_rename_reports_both_sides(repo: Path) -> None:
    git(repo, "mv", "src/a.py", "src/renamed.py")
    assert changed_files(repo, "HEAD") == {"src/a.py", "src/renamed.py"}


def test_subdirectory_root_is_relative_and_scoped(repo: Path) -> None:
    (repo / "src/a.py").write_text("changed")
    (repo / "docs/x.md").write_text("changed")
    (repo / "src/extra.py").write_text("new")
    assert changed_files(repo / "src", "HEAD") == {"a.py", "extra.py"}


def test_unknown_revision(repo: Path) -> None:
    with pytest.raises(GitError):
        changed_files(repo, "no-such-branch")


def test_option_like_revision_is_rejected(repo: Path) -> None:
    with pytest.raises(GitError, match="invalid revision"):
        changed_files(repo, "--output=/tmp/x")


def test_not_a_repository(tmp_path: Path) -> None:
    with pytest.raises(GitError):
        changed_files(tmp_path, "HEAD")


# -- CLI ---------------------------------------------------------------------------------

CLI_CONFIG = """
[task.up]
cmd = "tr a-z A-Z < src/a.txt > out/up.txt"
inputs = ["src/a.txt"]
outputs = ["out/up.txt"]

[task.twice]
cmd = "cat out/up.txt out/up.txt > out/twice.txt"
inputs = ["out/up.txt"]
outputs = ["out/twice.txt"]
deps = ["up"]

[task.other]
cmd = "cp src/b.txt out/b.txt"
inputs = ["src/b.txt"]
outputs = ["out/b.txt"]
"""


@pytest.fixture
def cli_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "cli"
    for rel, text in {"dagcache.toml": CLI_CONFIG, "src/a.txt": "a\n", "src/b.txt": "b\n",
                      ".gitignore": "out/\n.dagcache/\n"}.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    (root / "out").mkdir()
    git(root, "init", "-q", "-b", "main")
    git(root, "add", "-A")
    git(root, "commit", "-qm", "base")
    monkeypatch.chdir(root)
    return root


def test_cli_affected_lists_and_explains(
    cli_repo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["affected", "--since", "HEAD"]) == 0
    assert capsys.readouterr().out == ""
    (cli_repo / "src/a.txt").write_text("changed\n")
    assert main(["affected", "--since", "HEAD"]) == 0
    assert capsys.readouterr().out == "up\ntwice\n"
    assert main(["affected", "--since", "HEAD", "--why"]) == 0
    assert capsys.readouterr().out == (
        "up\tchanged: src/a.txt\ntwice\tdepends on an affected task\n"
    )
    assert main(["affected", "--since", "HEAD", "--json", "twice"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc == {"since": "HEAD", "tasks": ["twice"], "config_changed": False, "direct": {}}


def test_cli_affected_config_change(cli_repo: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (cli_repo / "dagcache.toml").write_text(CLI_CONFIG + "\n# tweak\n")
    assert main(["affected", "--since", "HEAD", "--why"]) == 0
    assert "other\tdagcache.toml changed" in capsys.readouterr().out


def test_cli_run_since_builds_only_affected(
    cli_repo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["run", "-q", "--since", "HEAD"]) == 0
    assert "nothing affected since HEAD" in capsys.readouterr().out
    (cli_repo / "src/b.txt").write_text("B\n")
    assert main(["run", "-q", "--since", "HEAD"]) == 0
    assert "OK: 1 built" in capsys.readouterr().out
    assert (cli_repo / "out/b.txt").read_text() == "B\n"
    assert not (cli_repo / "out/twice.txt").exists()
    assert main(["run", "-q", "--since", "HEAD", "up"]) == 0
    assert "nothing affected" in capsys.readouterr().out


def test_cli_bad_revision_is_usage_error(
    cli_repo: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["affected", "--since", "nope"]) == 2
    assert "dagcache: error:" in capsys.readouterr().err
