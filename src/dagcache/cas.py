"""Content-addressed blob store.

Blobs live at ``<root>/<digest[:2]>/<digest>``. Writes go to a temporary file in the
same directory and are published with ``os.replace``, so a reader never observes a
partially written blob and concurrent writers of the same content are harmless (the
content is identical by construction). Reads can verify the digest, so on-disk
corruption is detected rather than silently propagated into restored outputs.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_CHUNK = 1 << 20


class CorruptBlobError(Exception):
    """A stored blob's content no longer matches its digest."""

    def __init__(self, digest: str) -> None:
        self.digest = digest
        super().__init__(f"blob {digest} is corrupt")


class MissingBlobError(KeyError):
    """The requested digest is not in the store."""


@dataclass(frozen=True)
class StoreStats:
    blobs: int
    bytes: int


def check_digest(digest: str) -> None:
    if not _DIGEST_RE.match(digest):
        raise ValueError(f"not a sha256 hex digest: {digest!r}")


class ContentStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def path_for(self, digest: str) -> Path:
        check_digest(digest)
        return self.root / digest[:2] / digest

    def has(self, digest: str) -> bool:
        return self.path_for(digest).is_file()

    def _publish(self, tmp: Path, digest: str) -> bool:
        """Move ``tmp`` into place; return True if this call added a new blob."""
        dest = self.path_for(digest)
        if dest.is_file():
            tmp.unlink()
            return False
        os.replace(tmp, dest)
        return True

    def _tempfile(self, digest_hint: str = "") -> tuple[int, Path]:
        shard = self.root / (digest_hint[:2] if digest_hint else "tmp")
        shard.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=shard, prefix=".incoming-")
        return fd, Path(name)

    def put_bytes(self, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        if self.has(digest):
            return digest
        fd, tmp = self._tempfile(digest)
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        self._publish(tmp, digest)
        return digest

    def put_file(self, path: Path) -> str:
        """Stream ``path`` into the store, hashing while copying (one read pass)."""
        h = hashlib.sha256()
        fd, tmp = self._tempfile()
        try:
            with os.fdopen(fd, "wb") as out, path.open("rb") as src:
                while chunk := src.read(_CHUNK):
                    h.update(chunk)
                    out.write(chunk)
            digest = h.hexdigest()
            self.path_for(digest).parent.mkdir(parents=True, exist_ok=True)
            self._publish(tmp, digest)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return digest

    def verify(self, digest: str) -> bool:
        """True iff the blob exists and its content hashes to ``digest``."""
        p = self.path_for(digest)
        if not p.is_file():
            return False
        h = hashlib.sha256()
        with p.open("rb") as f:
            while chunk := f.read(_CHUNK):
                h.update(chunk)
        return h.hexdigest() == digest

    def read_bytes(self, digest: str, *, verify: bool = True) -> bytes:
        p = self.path_for(digest)
        try:
            data = p.read_bytes()
        except FileNotFoundError:
            raise MissingBlobError(digest) from None
        if verify and hashlib.sha256(data).hexdigest() != digest:
            raise CorruptBlobError(digest)
        return data

    def stage(
        self, digest: str, dest: Path, *, executable: bool = False, verify: bool = True
    ) -> Path:
        """Copy blob ``digest`` to a temporary file beside ``dest`` and return its path.

        The caller publishes it with ``os.replace``. With ``verify`` the copy is hashed
        as it is written and discarded on mismatch, so a corrupt blob never reaches the
        workspace. The staged file gets mode 0755 or 0644.
        """
        src = self.path_for(digest)
        if not src.is_file():
            raise MissingBlobError(digest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=dest.parent, prefix=f".{dest.name}.")
        tmp = Path(name)
        try:
            h = hashlib.sha256()
            with os.fdopen(fd, "wb") as out, src.open("rb") as f:
                while chunk := f.read(_CHUNK):
                    h.update(chunk)
                    out.write(chunk)
            if verify and h.hexdigest() != digest:
                raise CorruptBlobError(digest)
            tmp.chmod(0o755 if executable else 0o644)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        return tmp

    def copy_to(
        self, digest: str, dest: Path, *, executable: bool = False, verify: bool = True
    ) -> None:
        """Atomically materialise blob ``digest`` at ``dest`` (see :meth:`stage`)."""
        os.replace(self.stage(digest, dest, executable=executable, verify=verify), dest)

    def delete(self, digest: str) -> bool:
        try:
            self.path_for(digest).unlink()
        except FileNotFoundError:
            return False
        return True

    def digests(self) -> Iterator[str]:
        if not self.root.is_dir():
            return
        for shard in sorted(self.root.iterdir()):
            if not shard.is_dir() or len(shard.name) != 2:
                continue
            for p in sorted(shard.iterdir()):
                if _DIGEST_RE.match(p.name) and p.name.startswith(shard.name):
                    yield p.name

    def stats(self) -> StoreStats:
        count = total = 0
        for d in self.digests():
            count += 1
            total += self.path_for(d).stat().st_size
        return StoreStats(blobs=count, bytes=total)

    def clear(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)
