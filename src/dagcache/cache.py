"""Local cache: the CAS plus the action cache, with corruption treated as a miss.

Optionally backed by a :class:`~dagcache.remote.RemoteCache` as a second tier: a local
miss asks the remote, downloads the manifest and any blobs the local CAS lacks (each
verified), and then restores locally. Successful builds are written through to the
remote. Remote trouble never fails a build: after ``max_remote_errors`` consecutive
errors the remote is switched off for the rest of the run (a circuit breaker), so an
unreachable server costs at most a few timeouts rather than one per task.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from dagcache.action_cache import ActionCache, Manifest
from dagcache.cas import ContentStore, CorruptBlobError, MissingBlobError
from dagcache.hashing import CACHE_DIR_NAME
from dagcache.outputs import capture_outputs, restore_outputs
from dagcache.remote import RemoteCache, RemoteError


@dataclass
class CacheStats:
    hits: int = 0
    misses: int = 0
    evicted_corrupt: int = 0
    stores: int = 0
    remote_hits: int = 0
    remote_uploads: int = 0
    remote_errors: int = 0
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

    def __init__(
        self,
        directory: Path,
        *,
        remote: RemoteCache | None = None,
        remote_write: bool = True,
        max_remote_errors: int = 3,
    ) -> None:
        self.directory = directory
        self.cas = ContentStore(directory / "cas")
        self.ac = ActionCache(directory / "ac")
        self.stats = CacheStats()
        self.remote = remote
        self.remote_write = remote_write
        self.max_remote_errors = max_remote_errors
        self._remote_lock = threading.Lock()
        self._consecutive_errors = 0
        self.remote_disabled_reason: str | None = None
        self.last_remote_error: str | None = None

    @classmethod
    def for_project(
        cls, root: Path, *, remote: RemoteCache | None = None, remote_write: bool = True
    ) -> LocalCache:
        return cls(root / CACHE_DIR_NAME, remote=remote, remote_write=remote_write)

    # -- remote tier -------------------------------------------------------------------

    def _remote(self) -> RemoteCache | None:
        with self._remote_lock:
            return None if self.remote_disabled_reason else self.remote

    def _remote_ok(self) -> None:
        with self._remote_lock:
            self._consecutive_errors = 0

    def _remote_failed(self, err: RemoteError) -> None:
        self.stats.bump("remote_errors")
        with self._remote_lock:
            self.last_remote_error = str(err)
            self._consecutive_errors += 1
            if self._consecutive_errors >= self.max_remote_errors:
                self.remote_disabled_reason = str(err)

    def _fetch_remote(self, fingerprint: str) -> bool:
        """Copy a remote action (manifest and missing blobs) into the local cache."""
        remote = self._remote()
        if remote is None:
            return False
        try:
            manifest = remote.get_manifest(fingerprint)
            if manifest is None:
                self._remote_ok()
                return False
            for digest in sorted(manifest.blob_digests()):
                if self.cas.has(digest):
                    continue
                data = remote.get_blob(digest)
                if data is None:  # the server lost a blob: treat as a miss
                    self._remote_ok()
                    return False
                self.cas.put_bytes(data)
        except RemoteError as e:
            self._remote_failed(e)
            return False
        self._remote_ok()
        self.ac.put(fingerprint, manifest)
        self.stats.bump("remote_hits")
        return True

    def _upload(self, fingerprint: str, manifest: Manifest) -> None:
        remote = self._remote()
        if remote is None or not self.remote_write:
            return
        try:
            for digest in sorted(manifest.blob_digests()):
                if not remote.has_blob(digest):
                    remote.put_blob(self.cas.read_bytes(digest))
            remote.put_manifest(fingerprint, manifest)
        except RemoteError as e:
            self._remote_failed(e)
            return
        except (CorruptBlobError, MissingBlobError):
            return  # local damage: the next build re-runs and re-uploads
        self._remote_ok()
        self.stats.bump("remote_uploads")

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
        self._upload(fingerprint, manifest)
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
        if manifest is None and self._fetch_remote(fingerprint):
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
        self.ac.touch(fingerprint)
        self.stats.bump("hits")
        return CacheHit(manifest=manifest, stdout=stdout, stderr=stderr)
