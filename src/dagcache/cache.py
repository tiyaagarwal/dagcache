"""Local cache: the CAS plus the action cache, with corruption treated as a miss."""

from __future__ import annotations

import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from dagcache.action_cache import ActionCache, Manifest
from dagcache.cas import ContentStore, CorruptBlobError, MissingBlobError
from dagcache.hashing import CACHE_DIR_NAME
from dagcache.outputs import capture_outputs, restore_outputs


@dataclass
class CacheStats:
    hits: int = 0
    misses: int = 0
    evicted_corrupt: int = 0
    stores: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def bump(self, name: str) -> None:
        """Increment counter ``name``; safe to call from scheduler worker threads."""
        with self._lock:
            setattr(self, name, getattr(self, name) + 1)


@dataclass(frozen=True)
class CacheHit:
    manifest: Manifest
    stdout: bytes
    stderr: bytes


class LocalCache:
    """Cache rooted at ``<project>/.dagcache`` (or any directory).

    The cache is advisory: no state of the on-disk cache, however damaged, may make a
    task fail. A manifest that references a missing or corrupt blob is evicted (along
    with the corrupt blob) and the lookup reports a miss, so the task simply re-runs
    and repopulates the entry.
    """

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.cas = ContentStore(directory / "cas")
        self.ac = ActionCache(directory / "ac")
        self.stats = CacheStats()

    @classmethod
    def for_project(cls, root: Path) -> LocalCache:
        return cls(root / CACHE_DIR_NAME)

    def store(
        self,
        fingerprint: str,
        workspace: Path,
        output_patterns: Iterable[str],
        *,
        stdout: bytes,
        stderr: bytes,
        exit_code: int,
        duration_s: float,
    ) -> Manifest:
        manifest = Manifest(
            outputs=capture_outputs(workspace, output_patterns, self.cas),
            stdout_digest=self.cas.put_bytes(stdout),
            stderr_digest=self.cas.put_bytes(stderr),
            exit_code=exit_code,
            duration_s=duration_s,
        )
        # Blobs first, manifest last: a crash in between leaves only unreferenced blobs.
        self.ac.put(fingerprint, manifest)
        self.stats.bump("stores")
        return manifest

    def _evict(self, fingerprint: str, corrupt: str | None) -> None:
        self.ac.delete(fingerprint)
        if corrupt is not None:
            self.cas.delete(corrupt)
        self.stats.bump("evicted_corrupt")

    def peek(self, fingerprint: str) -> Manifest | None:
        """Manifest for ``fingerprint`` if every blob it references is present.

        Presence is checked but contents are not hashed; :meth:`restore` verifies.
        """
        manifest = self.ac.get(fingerprint)
        if manifest is None:
            return None
        if not all(self.cas.has(d) for d in manifest.blob_digests()):
            self._evict(fingerprint, None)
            return None
        return manifest

    def restore(
        self, fingerprint: str, workspace: Path, output_patterns: Iterable[str] = ()
    ) -> CacheHit | None:
        """Restore a cached action's outputs into ``workspace``; None on a miss."""
        manifest = self.peek(fingerprint)
        if manifest is None:
            self.stats.bump("misses")
            return None
        try:
            stdout = self.cas.read_bytes(manifest.stdout_digest)
            stderr = self.cas.read_bytes(manifest.stderr_digest)
            restore_outputs(workspace, manifest.outputs, self.cas, patterns=output_patterns)
        except CorruptBlobError as e:
            self._evict(fingerprint, e.digest)
            self.stats.bump("misses")
            return None
        except MissingBlobError:
            # Deleted concurrently (e.g. by gc) between peek and restore.
            self._evict(fingerprint, None)
            self.stats.bump("misses")
            return None
        self.stats.bump("hits")
        return CacheHit(manifest=manifest, stdout=stdout, stderr=stderr)
