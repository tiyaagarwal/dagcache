"""affected: changed paths -> directly affected tasks -> transitive dependents."""

import subprocess
from pathlib import Path

import pytest

from dagcache.affected import GitError, affected_since, affected_tasks, changed_files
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
