"""Action cache: task fingerprint -> manifest describing the action's result.

A manifest records everything needed to reproduce a task's effect without re-running
it: the output files (path, blob digest, executable bit, size), the digests of the
captured stdout/stderr, the exit code and how long the original run took. Manifests are
small JSON documents written atomically. Anything unreadable or malformed is treated as
a cache miss: a cache must never be able to make a build fail.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dagcache.cas import check_digest

MANIFEST_VERSION = 1
_PATH_RE = re.compile(r"^(?!/)(?!.*(?:^|/)\.\.(?:/|$))[^\0]+$")


class ManifestError(ValueError):
    """A manifest document is structurally invalid."""


@dataclass(frozen=True)
class OutputEntry:
    path: str
    digest: str
    executable: bool
    size: int


@dataclass(frozen=True)
class Manifest:
    outputs: tuple[OutputEntry, ...]
    stdout_digest: str
    stderr_digest: str
    exit_code: int
    duration_s: float

    def output_key(self) -> str:
        """Digest of the output tree alone (paths, contents, modes).

        Two runs that produce byte-identical outputs share an output key even when their
        fingerprints differ; this is what early cutoff keys dependents on.
        """
        h = hashlib.sha256(b"outputs-v1\0")
        for o in sorted(self.outputs, key=lambda o: o.path):
            h.update(f"{o.path}\0{o.digest}\0{'x' if o.executable else '-'}\n".encode())
        return h.hexdigest()

    def blob_digests(self) -> set[str]:
        return {o.digest for o in self.outputs} | {self.stdout_digest, self.stderr_digest}

    def to_json(self) -> dict[str, Any]:
        return {
            "version": MANIFEST_VERSION,
            "outputs": [
                {"path": o.path, "digest": o.digest, "executable": o.executable, "size": o.size}
                for o in self.outputs
            ],
            "stdout": self.stdout_digest,
            "stderr": self.stderr_digest,
            "exit_code": self.exit_code,
            "duration_s": self.duration_s,
        }

    @classmethod
    def from_json(cls, data: Any) -> Manifest:
        try:
            if data["version"] != MANIFEST_VERSION:
                raise ManifestError(f"unsupported manifest version {data['version']!r}")
            outputs = tuple(_parse_output(o) for o in data["outputs"])
            stdout, stderr = data["stdout"], data["stderr"]
            exit_code, duration = data["exit_code"], data["duration_s"]
        except (KeyError, TypeError) as e:
            raise ManifestError(f"malformed manifest: {e!r}") from e
        for d in (stdout, stderr):
            _digest(d)
        if type(exit_code) is not int:
            raise ManifestError("exit_code must be an integer")
        if type(duration) not in (int, float) or duration < 0:
            raise ManifestError("duration_s must be a non-negative number")
        paths = [o.path for o in outputs]
        if len(set(paths)) != len(paths):
            raise ManifestError("duplicate output paths")
        return cls(
            outputs=outputs,
            stdout_digest=stdout,
            stderr_digest=stderr,
            exit_code=exit_code,
            duration_s=float(duration),
        )


def _digest(value: Any) -> str:
    if not isinstance(value, str):
        raise ManifestError("digest must be a string")
    try:
        check_digest(value)
    except ValueError as e:
        raise ManifestError(str(e)) from e
    return value


def _parse_output(raw: Any) -> OutputEntry:
    if not isinstance(raw, dict):
        raise ManifestError("output entry must be an object")
    path, executable, size = raw.get("path"), raw.get("executable"), raw.get("size")
    if not isinstance(path, str) or not _PATH_RE.match(path):
        raise ManifestError(f"unsafe or invalid output path {path!r}")
    if not isinstance(executable, bool):
        raise ManifestError("executable must be a boolean")
    if type(size) is not int or size < 0:
        raise ManifestError("size must be a non-negative integer")
    return OutputEntry(path=path, digest=_digest(raw.get("digest")), executable=executable,
                       size=size)


class ActionCache:
    def __init__(self, root: Path) -> None:
        self.root = root

    def _path(self, fingerprint: str) -> Path:
        check_digest(fingerprint)
        return self.root / fingerprint[:2] / f"{fingerprint}.json"

    def get(self, fingerprint: str) -> Manifest | None:
        """Return the manifest for ``fingerprint``, or None on a miss or bad entry."""
        try:
            data = json.loads(self._path(fingerprint).read_text(encoding="utf-8"))
            return Manifest.from_json(data)
        except (OSError, ValueError):
            # ValueError covers JSONDecodeError, UnicodeDecodeError and ManifestError.
            return None

    def put(self, fingerprint: str, manifest: Manifest) -> None:
        dest = self._path(fingerprint)
        dest.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=dest.parent, prefix=".incoming-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(manifest.to_json(), f, sort_keys=True, separators=(",", ":"))
            os.replace(name, dest)
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise

    def delete(self, fingerprint: str) -> bool:
        try:
            self._path(fingerprint).unlink()
        except FileNotFoundError:
            return False
        return True

    def touch(self, fingerprint: str) -> None:
        """Mark an entry as just used (its mtime is the LRU clock for garbage collection)."""
        with contextlib.suppress(FileNotFoundError):
            os.utime(self._path(fingerprint))

    def last_used(self, fingerprint: str) -> float | None:
        try:
            return self._path(fingerprint).stat().st_mtime
        except FileNotFoundError:
            return None

    def fingerprints(self) -> list[str]:
        if not self.root.is_dir():
            return []
        return sorted(p.stem for p in self.root.glob("??/*.json"))
