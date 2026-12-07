"""Input discovery, file hashing and Merkle task fingerprints."""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Mapping
from pathlib import Path

from dagcache.config import Task

CACHE_DIR_NAME = ".dagcache"
_CHUNK = 1 << 20


def hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(_CHUNK):
            h.update(chunk)
    return h.hexdigest()


def _walk_files(directory: Path) -> Iterable[Path]:
    for dirpath, dirnames, filenames in os.walk(directory):
        dirnames[:] = sorted(d for d in dirnames if d != CACHE_DIR_NAME)
        for name in sorted(filenames):
            yield Path(dirpath) / name


def expand_globs(root: Path, patterns: Iterable[str]) -> list[str]:
    """Resolve glob ``patterns`` under ``root`` to sorted POSIX-style relative file paths.

    A pattern that matches a directory contributes every file beneath it. The
    ``.dagcache`` directory is never included, and symlinks that resolve outside ``root``
    are rejected so a task cannot read arbitrary files through a link.
    """
    root = root.resolve()
    found: set[str] = set()
    for pattern in patterns:
        for match in root.glob(pattern):
            files = _walk_files(match) if match.is_dir() else [match]
            for f in files:
                if not f.is_file():
                    continue
                resolved = f.resolve()
                if not resolved.is_relative_to(root):
                    raise ValueError(f"{f} resolves outside the project root")
                rel = f.relative_to(root)
                if CACHE_DIR_NAME in rel.parts:
                    continue
                found.add(rel.as_posix())
    return sorted(found)


def file_signature(path: Path) -> str:
    """Content hash plus the executable bit (a mode change must invalidate)."""
    executable = os.access(path, os.X_OK)
    return f"{hash_file(path)}:{'x' if executable else '-'}"


def digest_inputs(root: Path, patterns: Iterable[str]) -> dict[str, str]:
    """Map each input file's relative path to its content signature."""
    return {rel: file_signature(root / rel) for rel in expand_globs(root, patterns)}


def _field(h: hashlib._Hash, label: str, value: str) -> None:
    # Length-prefixed fields: ("ab","c") and ("a","bc") can never collide.
    for part in (label, value):
        raw = part.encode()
        h.update(len(raw).to_bytes(8, "big"))
        h.update(raw)


def fingerprint(
    task: Task,
    input_digests: Mapping[str, str],
    dep_fingerprints: Mapping[str, str],
) -> str:
    """Merkle fingerprint of a task: its definition, its inputs and its deps' fingerprints.

    A task's fingerprint changes iff its command, environment, declared output set, input
    contents or the fingerprint of any dependency changes, so invalidation propagates
    exactly to transitive dependents.
    """
    h = hashlib.sha256()
    _field(h, "v", "1")
    _field(h, "cmd", task.cmd)
    for k, v in task.env:
        _field(h, "env", f"{k}={v}")
    for o in sorted(task.outputs):
        _field(h, "out", o)
    for rel, sig in sorted(input_digests.items()):
        _field(h, "in", f"{rel}\0{sig}")
    for name in sorted(dep_fingerprints):
        _field(h, "dep", f"{name}\0{dep_fingerprints[name]}")
    return h.hexdigest()
