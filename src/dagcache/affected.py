"""Which tasks does a change since a git revision affect?

A task is *directly* affected when a changed path (modified, added, deleted, renamed,
staged, unstaged or untracked) is covered by one of its input patterns. Everything that
transitively depends on a directly affected task is affected too. A change to
``dagcache.toml`` itself can alter any command, so it conservatively affects every task.

This is a fast, cache-free pre-filter (for CI fan-out or a quick "what do I need to
test?"); fingerprints remain the source of truth for what actually re-runs.
"""

from __future__ import annotations

import subprocess
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from dagcache.config import Config
from dagcache.globmatch import covers_any
from dagcache.graph import Graph

CONFIG_NAME = "dagcache.toml"


class GitError(RuntimeError):
    """git is missing, the root is not in a repository, or the revision is unknown."""


def _git(root: Path, *args: str) -> list[str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), *args], capture_output=True, check=False
        )
    except FileNotFoundError as e:
        raise GitError("git is not installed") from e
    if proc.returncode != 0:
        msg = proc.stderr.decode("utf-8", errors="replace").strip()
        raise GitError(msg or f"git {' '.join(args)} failed")
    return [p for p in proc.stdout.decode("utf-8", errors="surrogateescape").split("\0") if p]


def changed_files(root: Path, since: str) -> set[str]:
    """Paths, relative to ``root``, that differ between ``since`` and the working tree.

    Includes committed, staged and unstaged changes, deletions, both sides of renames
    (rename detection is off) and untracked files that are not ignored. Paths outside
    ``root`` (when it is a subdirectory of the repository) are dropped.
    """
    if since.startswith("-"):
        raise GitError(f"invalid revision {since!r}")
    _git(root, "rev-parse", "--verify", "--quiet", f"{since}^{{commit}}")
    diff = _git(root, "diff", "--name-only", "--no-renames", "-z", "--relative", since, "--")
    untracked = _git(root, "ls-files", "--others", "--exclude-standard", "-z", "--", ".")
    return set(diff) | set(untracked)


@dataclass(frozen=True)
class Affected:
    tasks: list[str]
    """Affected tasks in topological order."""
    direct: dict[str, list[str]] = field(default_factory=dict)
    """Directly affected task -> the changed paths that matched its inputs."""
    config_changed: bool = False


def affected_tasks(cfg: Config, changed: Iterable[str]) -> Affected:
    changed = sorted(set(changed))
    graph = Graph.from_config(cfg)
    if CONFIG_NAME in changed:
        return Affected(tasks=graph.order, config_changed=True)
    direct: dict[str, list[str]] = {}
    for name, task in cfg.tasks.items():
        hits = [p for p in changed if covers_any(task.inputs, p)]
        if hits:
            direct[name] = hits
    closure = graph.dependents_closure(direct)
    return Affected(tasks=[n for n in graph.order if n in closure], direct=direct)


def affected_since(cfg: Config, since: str) -> Affected:
    return affected_tasks(cfg, changed_files(cfg.root, since))
