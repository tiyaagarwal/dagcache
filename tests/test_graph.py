from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dagcache.config import parse_config
from dagcache.graph import CycleError, Graph


def g(**deps: tuple[str, ...]) -> Graph:
    return Graph(dict(deps))


def test_order_puts_dependencies_first_and_is_deterministic() -> None:
    graph = g(a=(), b=("a",), c=("a",), d=("b", "c"))
    assert graph.order == ["a", "b", "c", "d"]
    assert graph.order == Graph(dict(reversed(list(graph.deps.items())))).order


def test_cycle_is_reported_as_a_concrete_path() -> None:
    with pytest.raises(CycleError) as e:
        g(a=("c",), b=("a",), c=("b",), ok=())
    assert e.value.cycle[0] == e.value.cycle[-1]
    assert set(e.value.cycle) == {"a", "b", "c"}
    assert "->" in str(e.value)


def test_cycle_reachable_from_acyclic_tail() -> None:
    with pytest.raises(CycleError) as e:
        g(root=("x",), x=("y",), y=("x",))
    assert set(e.value.cycle) == {"x", "y"}


def test_closures() -> None:
    graph = g(a=(), b=("a",), c=("b",), d=(), e=("d", "c"))
    assert graph.closure(["c"]) == {"a", "b", "c"}
    assert graph.dependents_closure(["a"]) == {"a", "b", "c", "e"}
    assert graph.closure([]) == set()


def test_levels_group_independent_tasks() -> None:
    graph = g(a=(), b=(), c=("a", "b"), d=("c",), e=("a",))
    assert graph.levels() == [["a", "b"], ["c", "e"], ["d"]]


def test_empty_graph() -> None:
    graph = Graph({})
    assert graph.order == [] and graph.levels() == []


def test_from_config() -> None:
    cfg = parse_config('[task.a]\ncmd="x"\n[task.b]\ncmd="y"\ndeps=["a"]\n', Path("/p"))
    assert Graph.from_config(cfg).order == ["a", "b"]


@st.composite
def dags(draw: st.DrawFn) -> dict[str, tuple[str, ...]]:
    n = draw(st.integers(min_value=0, max_value=25))
    names = [f"t{i}" for i in range(n)]
    out: dict[str, tuple[str, ...]] = {}
    for i, name in enumerate(names):
        pool = names[:i]
        deps = draw(st.lists(st.sampled_from(pool), unique=True)) if pool else []
        out[name] = tuple(deps)
    perm = draw(st.permutations(names))
    return {k: out[k] for k in perm}


@given(dags())
def test_random_dag_order_is_valid(deps: dict[str, tuple[str, ...]]) -> None:
    graph = Graph(deps)
    pos = {n: i for i, n in enumerate(graph.order)}
    assert set(pos) == set(deps)
    for n, ds in deps.items():
        assert all(pos[d] < pos[n] for d in ds)
    flat = [n for level in graph.levels() for n in level]
    assert sorted(flat) == sorted(deps)


@given(dags(), st.data())
def test_random_closure_properties(deps: dict[str, tuple[str, ...]], data: st.DataObject) -> None:
    graph = Graph(deps)
    if not deps:
        return
    root = data.draw(st.sampled_from(sorted(deps)))
    up = graph.closure([root])
    assert root in up
    assert all(d in up for n in up for d in deps[n])
    down = graph.dependents_closure([root])
    assert all(root in graph.closure([n]) for n in down)
