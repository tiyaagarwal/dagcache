"""Garbage collection for a cache directory: age limit, then LRU down to a size budget.

1. Every action entry older than ``max_age_s`` (by last use) is dropped.
2. If the blobs reachable from the remaining entries still exceed ``max_bytes``, entries
   are dropped least-recently-used first. Blobs are shared between entries, so each
   eviction frees only the blobs no surviving entry references (tracked by refcount).
3. Blobs referenced by no surviving entry are deleted, except blobs younger than
   ``grace_s``: a concurrent build writes blobs *before* the manifest that references
   them, and must not lose them in between. Abandoned temporary files are swept with the
   same grace period.

Manifests are deleted before blobs, so at no point does an entry reference a blob that
GC has removed. (If a concurrent reader still races, the cache treats it as a miss.)
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from dagcache.action_cache import ActionCache, Manifest
from dagcache.cas import ContentStore

DEFAULT_GRACE_S = 3600.0


@dataclass
class GcReport:
    entries_before: int = 0
    entries_removed: list[str] = field(default_factory=list)
    blobs_removed: int = 0
    bytes_freed: int = 0
    bytes_kept: int = 0
    temp_files_removed: int = 0
    dry_run: bool = False

    @property
    def entries_kept(self) -> int:
        return self.entries_before - len(self.entries_removed)


def _size(cas: ContentStore, digest: str) -> int:
    try:
        return cas.path_for(digest).stat().st_size
    except FileNotFoundError:
        return 0


def _mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except FileNotFoundError:
        return 0.0


def collect(
    cache_dir: Path,
    *,
    max_bytes: int | None = None,
    max_age_s: float | None = None,
    grace_s: float = DEFAULT_GRACE_S,
    now: float | None = None,
    dry_run: bool = False,
) -> GcReport:
    """Collect garbage in the cache at ``cache_dir`` (a ``.dagcache`` or server root)."""
    if max_bytes is not None and max_bytes < 0:
        raise ValueError("max_bytes must be >= 0")
    if max_age_s is not None and max_age_s < 0:
        raise ValueError("max_age_s must be >= 0")
    now = time.time() if now is None else now
    cas = ContentStore(cache_dir / "cas")
    ac = ActionCache(cache_dir / "ac")
    report = GcReport(dry_run=dry_run)

    entries: dict[str, tuple[float, Manifest | None]] = {}
    for fp in ac.fingerprints():
        entries[fp] = (ac.last_used(fp) or 0.0, ac.get(fp))
    report.entries_before = len(entries)

    # Unreadable manifests and expired entries go first.
    doomed = {fp for fp, (_, m) in entries.items() if m is None}
    if max_age_s is not None:
        doomed |= {fp for fp, (used, _) in entries.items() if now - used > max_age_s}

    refs: Counter[str] = Counter()
    live = {fp: m for fp, (_, m) in entries.items() if m is not None and fp not in doomed}
    for m in live.values():
        refs.update(m.blob_digests())
    sizes = {d: _size(cas, d) for d in refs}
    total = sum(sizes.values())

    if max_bytes is not None and total > max_bytes:
        for fp in sorted(live, key=lambda f: (entries[f][0], f)):
            if total <= max_bytes:
                break
            doomed.add(fp)
            for d in live[fp].blob_digests():
                refs[d] -= 1
                if refs[d] == 0:
                    total -= sizes[d]
    report.entries_removed = sorted(doomed)
    report.bytes_kept = total
    keep = {d for d, n in refs.items() if n > 0}

    if not dry_run:
        for fp in report.entries_removed:
            ac.delete(fp)
    for digest in list(cas.digests()):
        if digest in keep:
            continue
        path = cas.path_for(digest)
        if now - _mtime(path) < grace_s:
            report.bytes_kept += _size(cas, digest)
            continue
        report.blobs_removed += 1
        report.bytes_freed += _size(cas, digest)
        if not dry_run:
            cas.delete(digest)
    for root in (cas.root, ac.root):
        for tmp in root.glob("*/.incoming-*") if root.is_dir() else ():
            if now - _mtime(tmp) >= grace_s:
                report.temp_files_removed += 1
                if not dry_run:
                    tmp.unlink(missing_ok=True)
    return report
