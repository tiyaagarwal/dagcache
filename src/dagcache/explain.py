"""Why is a task stale? Fingerprint components, remembered and diffed.

A fingerprint is a single opaque hash, so on its own it can only say *that* a task must
re-run. To say *why*, every successful run also saves the fingerprint's components (a
:class:`Snapshot`) under ``.dagcache/history``. :func:`explain` recomputes the current
components from the working tree and diffs them against the last snapshot.

History is advisory like the cache: an unreadable or malformed record is ignored.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dagcache.cache import LocalCache
from dagcache.config import Config, Task
from dagcache.graph import Graph
from dagcache.hashing import digest_inputs, fingerprint


@dataclass(frozen=True)
class Snapshot:
    fingerprint: str
    cmd: str
    env: dict[str, str]
    outputs: tuple[str, ...]
    inputs: dict[str, str]
    deps: dict[str, str]

    @classmethod
    def of(
        cls, task: Task, inputs: Mapping[str, str], deps: Mapping[str, str]
    ) -> Snapshot:
        return cls(
            fingerprint=fingerprint(task, inputs, deps),
            cmd=task.cmd,
            env=dict(task.env),
            outputs=tuple(sorted(task.outputs)),
            inputs=dict(inputs),
            deps=dict(deps),
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "fingerprint": self.fingerprint, "cmd": self.cmd, "env": self.env,
            "outputs": list(self.outputs), "inputs": self.inputs, "deps": self.deps,
        }

    @classmethod
    def from_json(cls, data: Any) -> Snapshot:
        if not isinstance(data, dict):
            raise ValueError("snapshot must be an object")
        fp, cmd = data.get("fingerprint"), data.get("cmd")
        env, outputs = data.get("env"), data.get("outputs")
        inputs, deps = data.get("inputs"), data.get("deps")
        if not (isinstance(fp, str) and isinstance(cmd, str) and isinstance(outputs, list)):
            raise ValueError("bad snapshot fields")
        for m in (env, inputs, deps):
            if not isinstance(m, dict) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in m.items()
            ):
                raise ValueError("bad snapshot mapping")
        if not all(isinstance(o, str) for o in outputs):
            raise ValueError("bad snapshot outputs")
        return cls(fp, cmd, env, tuple(outputs), inputs, deps)  # type: ignore[arg-type]


class History:
    """Last successful snapshot per task name."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def _path(self, name: str) -> Path:
        # Task names may contain ':' and other characters awkward in file names.
        return self.directory / (hashlib.sha256(name.encode()).hexdigest()[:32] + ".json")

    def save(self, name: str, snap: Snapshot) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.directory, prefix=".tmp-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"task": name, **snap.to_json()}, f, sort_keys=True)
            os.replace(tmp, self._path(name))
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def load(self, name: str) -> Snapshot | None:
        try:
            data = json.loads(self._path(name).read_text(encoding="utf-8"))
            if not isinstance(data, dict) or data.get("task") != name:
                return None
            return Snapshot.from_json(data)
        except (OSError, ValueError):
            return None


def _diff_map(kind: str, old: Mapping[str, str], new: Mapping[str, str]) -> list[str]:
    out: list[str] = []
    for k in sorted(old.keys() | new.keys()):
        if k not in old:
            out.append(f"{kind} added: {k}")
        elif k not in new:
            out.append(f"{kind} removed: {k}")
        elif old[k] != new[k]:
            out.append(f"{kind} changed: {k}")
    return out


def diff(old: Snapshot, new: Snapshot) -> list[str]:
    """Human-readable differences between two snapshots, most fundamental first."""
    reasons: list[str] = []
    if old.cmd != new.cmd:
        reasons.append("command changed")
    reasons += _diff_map("env", old.env, new.env)
    if old.outputs != new.outputs:
        reasons.append("declared outputs changed")
    reasons += _diff_map("input", old.inputs, new.inputs)
    reasons += _diff_map("dependency", old.deps, new.deps)
    return reasons


@dataclass(frozen=True)
class Explanation:
    name: str
    fingerprint: str
    cached: bool
    reasons: tuple[str, ...]
    """Empty when the task would be a cache hit."""


def explain(
    cfg: Config,
    cache: LocalCache,
    history: History,
    targets: Iterable[str] | None = None,
    *,
    early_cutoff: bool = False,
) -> dict[str, Explanation]:
    """Predict, without running anything, which tasks would re-run and why.

    Fingerprints are computed from the files currently on disk. For a task downstream of
    a stale task this is a prediction: once its dependency re-runs, its inputs may change
    again, so such tasks are also reported as stale because of the dependency.
    """
    graph = Graph.from_config(cfg)
    wanted = graph.closure(targets if targets is not None else cfg.tasks)
    result: dict[str, Explanation] = {}
    keys: dict[str, str] = {}
    for name in graph.order:
        if name not in wanted:
            continue
        task = cfg.tasks[name]
        deps = {d: keys[d] for d in task.deps}
        current = Snapshot.of(task, digest_inputs(cfg.root, task.inputs), deps)
        keys[name] = current.fingerprint
        if early_cutoff:
            manifest = cache.peek(current.fingerprint)
            if manifest is not None:
                keys[name] = f"out:{manifest.output_key()}"
        stale = [d for d in task.deps if result[d].reasons]
        reasons: list[str] = []
        if stale or cache.peek(current.fingerprint) is None:
            reasons = [f"dependency will re-run: {d}" for d in stale]
            previous = history.load(name)
            if previous is None:
                reasons.append("no previous build recorded")
            else:
                # A stale dependency already explains its own fingerprint change.
                reasons += [r for r in diff(previous, current)
                            if r.removeprefix("dependency changed: ") not in stale]
            if not reasons:
                reasons.append("cache entry missing (evicted or cleaned)")
        result[name] = Explanation(name, current.fingerprint, not reasons, tuple(reasons))
    return result
