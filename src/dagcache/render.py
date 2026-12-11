"""Rendering the task graph as Graphviz DOT or Mermaid.

Edges point from a dependency to the task that needs it, matching the direction work
flows. Output is deterministic (tasks in topological order, edges sorted) so rendered
graphs can be diffed and committed.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from dagcache.graph import Graph


def _edges(graph: Graph, nodes: set[str]) -> list[tuple[str, str]]:
    return sorted((d, n) for n in nodes for d in graph.deps[n] if d in nodes)


def _select(graph: Graph, targets: Iterable[str] | None) -> list[str]:
    if targets is None:
        return graph.order
    keep = graph.closure(targets)
    return [n for n in graph.order if n in keep]


def _dot_quote(s: str) -> str:
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


def to_dot(
    graph: Graph,
    targets: Iterable[str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> str:
    """Graphviz DOT for ``targets`` and their dependencies (default: every task).

    ``labels`` optionally adds a second line to a node, e.g. its status.
    """
    nodes = _select(graph, targets)
    lines = ["digraph dagcache {", "  rankdir=LR;", "  node [shape=box];"]
    for n in nodes:
        parts = [n] if not labels or n not in labels else [n, labels[n]]
        # Escape each line separately so the DOT line break is not itself escaped.
        label = '"' + "\\n".join(_dot_quote(p)[1:-1] for p in parts) + '"'
        lines.append(f"  {_dot_quote(n)} [label={label}];")
    for a, b in _edges(graph, set(nodes)):
        lines.append(f"  {_dot_quote(a)} -> {_dot_quote(b)};")
    lines.append("}")
    return "\n".join(lines) + "\n"


def to_mermaid(
    graph: Graph,
    targets: Iterable[str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> str:
    """Mermaid ``flowchart`` for ``targets`` and their dependencies.

    Task names may contain characters Mermaid treats specially (``.``, ``:``, ``-``),
    so nodes get positional ids and the name goes in a quoted label.
    """
    nodes = _select(graph, targets)
    ids = {n: f"t{i}" for i, n in enumerate(nodes)}
    lines = ["flowchart LR"]
    for n in nodes:
        text = n if not labels or n not in labels else f"{n}<br/>{labels[n]}"
        lines.append(f'  {ids[n]}["{text.replace(chr(34), "#quot;")}"]')
    for a, b in _edges(graph, set(nodes)):
        lines.append(f"  {ids[a]} --> {ids[b]}")
    return "\n".join(lines) + "\n"
