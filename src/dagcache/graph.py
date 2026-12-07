"""Task graph: topological ordering, cycle detection, reachability."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable

from dagcache.config import Config


class CycleError(ValueError):
    """Raised when the dependency graph contains a cycle."""

    def __init__(self, cycle: list[str]) -> None:
        self.cycle = cycle
        super().__init__("dependency cycle: " + " -> ".join(cycle))


class Graph:
    def __init__(self, deps: dict[str, tuple[str, ...]]) -> None:
        self.deps = deps
        self.dependents: dict[str, list[str]] = {n: [] for n in deps}
        for name, ds in deps.items():
            for d in ds:
                self.dependents[d].append(name)
        for lst in self.dependents.values():
            lst.sort()
        self._order = self._toposort()

    @classmethod
    def from_config(cls, cfg: Config) -> Graph:
        return cls({n: t.deps for n, t in cfg.tasks.items()})

    @property
    def order(self) -> list[str]:
        """A deterministic topological order (dependencies first)."""
        return list(self._order)

    def _toposort(self) -> list[str]:
        indegree = {n: len(ds) for n, ds in self.deps.items()}
        ready = deque(sorted(n for n, d in indegree.items() if d == 0))
        out: list[str] = []
        while ready:
            n = ready.popleft()
            out.append(n)
            for m in self.dependents[n]:
                indegree[m] -= 1
                if indegree[m] == 0:
                    ready.append(m)
        if len(out) != len(self.deps):
            raise CycleError(self._find_cycle(set(self.deps) - set(out)))
        return out

    def _find_cycle(self, candidates: set[str]) -> list[str]:
        """Return one concrete cycle (first node repeated at the end)."""
        # Every candidate node has a dependency inside the candidate set, so walking
        # dependencies must eventually revisit a node.
        node = min(candidates)
        seen: dict[str, int] = {}
        path: list[str] = []
        while node not in seen:
            seen[node] = len(path)
            path.append(node)
            node = min(d for d in self.deps[node] if d in candidates)
        cycle = path[seen[node] :]
        return [*cycle, node]

    def closure(self, roots: Iterable[str]) -> set[str]:
        """``roots`` plus everything they transitively depend on."""
        seen: set[str] = set()
        stack = list(roots)
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            stack.extend(self.deps[n])
        return seen

    def dependents_closure(self, roots: Iterable[str]) -> set[str]:
        """``roots`` plus everything that transitively depends on them."""
        seen: set[str] = set()
        stack = list(roots)
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            stack.extend(self.dependents[n])
        return seen

    def levels(self) -> list[list[str]]:
        """Group tasks by longest-path depth; tasks in a level are independent."""
        depth: dict[str, int] = {}
        for n in self._order:
            depth[n] = 1 + max((depth[d] for d in self.deps[n]), default=-1)
        out: list[list[str]] = [[] for _ in range(max(depth.values(), default=-1) + 1)]
        for n in self._order:
            out[depth[n]].append(n)
        return [sorted(level) for level in out]
