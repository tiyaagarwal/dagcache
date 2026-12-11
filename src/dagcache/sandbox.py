"""Per-task scratch directories that contain only what a task declared.

In hermetic mode a task does not run in the project root. It runs in a fresh directory
holding copies of its declared inputs plus the outputs of its *direct* dependencies, so
an undeclared read fails loudly (file not found) instead of silently producing a result
the cache key does not cover. Staged files are made read-only to catch in-place edits.

After the command finishes, :func:`audit` compares the directory with what was staged
and declared and reports two kinds of hermeticity violation:

* **undeclared outputs**: files the task created that match none of its output globs
  (they would be silently dropped by the cache, so a cached build differs from a fresh
  one);
* **modified inputs**: staged files whose content or mode changed (the task mutates
  its own inputs, so re-running it is not idempotent).
"""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from dagcache.hashing import expand_globs, file_signature

_READ_ONLY = stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH
_EXEC = stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH


@dataclass(frozen=True)
class Sandbox:
    path: Path
    staged: dict[str, str]
    """Relative path -> file signature at staging time."""

    def remove(self) -> None:
        shutil.rmtree(self.path, ignore_errors=True)


@dataclass(frozen=True)
class Audit:
    undeclared_outputs: tuple[str, ...] = ()
    modified_inputs: tuple[str, ...] = ()

    @property
    def clean(self) -> bool:
        return not self.undeclared_outputs and not self.modified_inputs

    def messages(self) -> list[str]:
        return [f"undeclared output {p!r}" for p in self.undeclared_outputs] + [
            f"modified input {p!r}" for p in self.modified_inputs
        ]


def output_dirs(patterns: Iterable[str]) -> list[str]:
    """Directories that must exist for a task to write its declared outputs.

    For each pattern this is the literal directory prefix before the last component and
    before the first glob metacharacter: ``build/gen/*.o`` needs ``build/gen`` and
    ``out/**/x`` needs ``out``. The last component is never created, since a pattern may
    name a file.
    """
    dirs: set[str] = set()
    for pattern in patterns:
        literal: list[str] = []
        for part in Path(pattern).parts[:-1]:
            if any(c in part for c in "*?["):
                break
            literal.append(part)
        if literal:
            dirs.add("/".join(literal))
    return sorted(dirs)


def create_sandbox(
    root: Path, files: Iterable[str], parent: Path, output_patterns: Iterable[str] = ()
) -> Sandbox:
    """Copy ``files`` (paths relative to ``root``) into a new directory under ``parent``.

    The parent directories of ``output_patterns`` are created too, as a build system
    would, so ``cmd > build/out.txt`` works without a ``mkdir -p`` in every task.
    """
    parent.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix="sbx-", dir=parent))
    staged: dict[str, str] = {}
    try:
        for d in output_dirs(output_patterns):
            (path / d).mkdir(parents=True, exist_ok=True)
        for rel in sorted(set(files)):
            src = root / rel
            dest = path / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dest)
            mode = _READ_ONLY | (_EXEC if os.access(src, os.X_OK) else 0)
            dest.chmod(mode)
            staged[rel] = file_signature(dest)
    except BaseException:
        shutil.rmtree(path, ignore_errors=True)
        raise
    return Sandbox(path, staged)


def _all_files(directory: Path) -> list[str]:
    out = []
    for dirpath, _, filenames in os.walk(directory):
        for name in filenames:
            out.append((Path(dirpath) / name).relative_to(directory).as_posix())
    return sorted(out)


def audit(sandbox: Sandbox, output_patterns: Iterable[str]) -> Audit:
    declared = set(expand_globs(sandbox.path, output_patterns))
    present = _all_files(sandbox.path)
    undeclared = [p for p in present if p not in sandbox.staged and p not in declared]
    modified = [
        rel
        for rel, sig in sandbox.staged.items()
        if rel not in declared
        and (
            not (sandbox.path / rel).is_file()
            or file_signature(sandbox.path / rel) != sig
        )
    ]
    return Audit(tuple(undeclared), tuple(sorted(modified)))
