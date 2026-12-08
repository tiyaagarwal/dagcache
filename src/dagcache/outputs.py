"""Capturing task outputs into the CAS and restoring them into a workspace."""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path

from dagcache.action_cache import OutputEntry
from dagcache.cas import ContentStore
from dagcache.hashing import expand_globs


def capture_outputs(
    root: Path, patterns: Iterable[str], store: ContentStore
) -> tuple[OutputEntry, ...]:
    """Store every file matching ``patterns`` under ``root`` and describe it."""
    entries = []
    for rel in expand_globs(root, patterns):
        path = root / rel
        digest = store.put_file(path)
        entries.append(
            OutputEntry(
                path=rel,
                digest=digest,
                executable=os.access(path, os.X_OK),
                size=path.stat().st_size,
            )
        )
    return tuple(entries)


def restore_outputs(
    root: Path,
    entries: Iterable[OutputEntry],
    store: ContentStore,
    *,
    patterns: Iterable[str] = (),
) -> None:
    """Make the workspace's outputs exactly match ``entries``.

    Restoration is all-or-nothing with respect to blob integrity: every blob is first
    staged (and verified) next to its destination, and only when all of them are good
    are they renamed into place. A missing or corrupt blob therefore raises before the
    workspace is touched. Files that currently match the task's output ``patterns`` but
    are not in the manifest are stale leftovers of an earlier run and are removed.
    """
    entries = list(entries)
    root = root.resolve()
    keep = {e.path for e in entries}
    # Computed before staging so the staged temp files are never mistaken for stale ones.
    stale = [rel for rel in expand_globs(root, patterns) if rel not in keep]
    staged: list[tuple[Path, Path]] = []
    try:
        for e in entries:
            dest = root / e.path
            if not dest.resolve().is_relative_to(root):
                raise ValueError(f"output {e.path!r} resolves outside {root}")
            staged.append((store.stage(e.digest, dest, executable=e.executable), dest))
    except BaseException:
        for tmp, _ in staged:
            tmp.unlink(missing_ok=True)
        raise
    for rel in stale:
        (root / rel).unlink(missing_ok=True)
    for tmp, dest in staged:
        os.replace(tmp, dest)
