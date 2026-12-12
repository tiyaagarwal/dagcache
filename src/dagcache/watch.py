"""Polling watch mode: rebuild when a task input (or the config) changes.

Polling is portable and dependency-free. Each poll stats the watched files (no hashing);
a changed ``(mtime_ns, size)`` triggers a rebuild, and fingerprints then decide what
actually re-runs, so a touch without a content change costs one cheap cache-hit build.

Two details keep it from misfiring:

* Declared outputs are never watched, even when another task lists them as inputs;
  otherwise every build would change its own trigger set and loop forever.
* After a change is seen, the tree must be quiet for ``debounce_s`` before building, so
  an editor's save-rename-chmod sequence or a ``git checkout`` causes one build, not five.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from dagcache.config import Config
from dagcache.hashing import expand_globs

Signature = dict[str, tuple[int, int]]


def watched_files(cfg: Config, config_path: Path, tasks: Iterable[str] | None = None) -> Signature:
    """``(mtime_ns, size)`` of every input of ``tasks`` (default all) and of the config."""
    names = list(tasks) if tasks is not None else list(cfg.tasks)
    outputs = set(expand_globs(cfg.root, [o for t in cfg.tasks.values() for o in t.outputs]))
    sig: Signature = {}
    patterns = [p for n in names for p in cfg.tasks[n].inputs]
    for rel in expand_globs(cfg.root, patterns):
        if rel in outputs:
            continue
        try:
            st = (cfg.root / rel).stat()
        except FileNotFoundError:
            continue  # deleted between glob and stat; the next poll sees it gone
        sig[rel] = (st.st_mtime_ns, st.st_size)
    try:
        st = config_path.stat()
        sig[f"<config:{config_path.name}>"] = (st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        pass
    return sig


def diff(old: Signature, new: Signature) -> list[str]:
    return sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k))


@dataclass
class Watcher:
    snapshot: Callable[[], Signature]
    build: Callable[[list[str]], None]
    """Called with the changed paths (empty for the initial build)."""
    interval_s: float = 0.5
    debounce_s: float = 0.2
    sleep: Callable[[float], None] = time.sleep

    def _settle(self, sig: Signature) -> Signature:
        """Re-scan until two consecutive scans agree (the tree is quiet)."""
        while True:
            self.sleep(self.debounce_s)
            again = self.snapshot()
            if again == sig:
                return sig
            sig = again

    def run(self, max_builds: int | None = None) -> int:
        """Build now, then once per settled change; returns the number of builds."""
        current = self.snapshot()
        self.build([])
        builds = 1
        while max_builds is None or builds < max_builds:
            self.sleep(self.interval_s)
            seen = self.snapshot()
            if seen == current:
                continue
            settled = self._settle(seen)
            changed = diff(current, settled)
            current = settled
            if changed:
                self.build(changed)
                builds += 1
        return builds
