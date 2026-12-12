"""Critical path (checked against brute force), parallelism and Chrome trace lanes."""

import json
from itertools import pairwise

from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.graph import Graph
from dagcache.scheduler import BuildReport, Status, TaskReport
from dagcache.timing import analyse, chrome_trace, critical_path, format_timing

DIAMOND = Graph({"a": (), "b": ("a",), "c": ("a",), "d": ("b", "c")})


def test_diamond_takes_slow_branch() -> None:
    cp = critical_path(DIAMOND, {"a": 1, "b": 5, "c": 2, "d": 1})
    assert cp.tasks == ["a", "b", "d"] and cp.duration_s == 7


def test_tasks_outside_durations_are_ignored() -> None:
    cp = critical_path(DIAMOND, {"a": 1, "c": 2})
    assert cp.tasks == ["a", "c"] and cp.duration_s == 3


def test_empty_and_ties() -> None:
    assert critical_path(DIAMOND, {}).tasks == []
    cp = critical_path(DIAMOND, {"a": 1, "b": 1, "c": 1, "d": 1})
    assert cp.tasks == ["a", "b", "d"]  # deterministic tie-break


@st.composite
def weighted_dags(draw: st.DrawFn) -> tuple[Graph, dict[str, float]]:
    n = draw(st.integers(1, 7))
    names = [f"t{i}" for i in range(n)]
    deps = {
        names[i]: tuple(d for j, d in enumerate(names[:i]) if draw(st.booleans()))
        for i in range(n)
    }
    durs = {name: float(draw(st.integers(0, 20))) for name in names}
    return Graph(deps), durs


def all_paths(g: Graph) -> list[list[str]]:
    out: list[list[str]] = []

    def extend(path: list[str]) -> None:
        out.append(path)
        for m in g.dependents[path[-1]]:
            extend([*path, m])

    for n in g.order:
        extend([n])
    return out


@settings(max_examples=200, deadline=None)
@given(weighted_dags())
def test_matches_brute_force(case: tuple[Graph, dict[str, float]]) -> None:
    g, durs = case
    cp = critical_path(g, durs)
    best = max(sum(durs[n] for n in p) for p in all_paths(g))
    assert cp.duration_s == best
    assert sum(durs[n] for n in cp.tasks) == best
    for a, b in pairwise(cp.tasks):  # it really is a dependency chain
        assert a in g.deps[b]


def report(*rows: tuple[str, Status, float, float], wall: float) -> BuildReport:
    r = BuildReport(wall_s=wall)
    for name, status, start, dur in rows:
        r.tasks[name] = TaskReport(name, status, start_s=start, duration_s=dur)
    return r


SAMPLE = report(
    ("a", Status.BUILT, 0.0, 1.0),
    ("b", Status.BUILT, 1.0, 3.0),
    ("c", Status.CACHED, 1.0, 0.5),
    ("d", Status.SKIPPED, 0.0, 0.0),
    wall=4.5,
)


def test_analyse() -> None:
    t = analyse(DIAMOND, SAMPLE)
    assert t.critical.tasks == ["a", "b"] and t.critical.duration_s == 4.0
    assert t.work_s == 4.5 and t.parallelism == 1.0 and t.overhead_s == 0.5
    text = format_timing(t)
    assert "critical path 4.00s: a -> b" in text and "parallelism 1.0x" in text


def test_zero_wall() -> None:
    t = analyse(DIAMOND, BuildReport())
    assert t.parallelism == 0.0 and "(none)" in format_timing(t)


def test_chrome_trace_lanes_and_flags() -> None:
    doc = chrome_trace(SAMPLE, DIAMOND)
    json.dumps(doc)  # serialisable
    spans = {e["name"]: e for e in doc["traceEvents"] if e["ph"] == "X"}
    assert set(spans) == {"a", "b", "c"}  # skipped tasks have no span
    assert spans["b"]["ts"] == 1_000_000 and spans["b"]["dur"] == 3_000_000
    assert spans["a"]["tid"] == 0
    assert {spans["b"]["tid"], spans["c"]["tid"]} == {0, 1}  # b and c overlap
    assert spans["b"]["args"]["critical"] and not spans["c"]["args"]["critical"]


@settings(max_examples=100, deadline=None)
@given(st.lists(st.tuples(st.integers(0, 50), st.integers(1, 20)), min_size=1, max_size=12))
def test_lane_count_is_peak_concurrency(intervals: list[tuple[int, int]]) -> None:
    rows = [(f"t{i}", Status.BUILT, float(s), float(d)) for i, (s, d) in enumerate(intervals)]
    doc = chrome_trace(report(*rows, wall=100.0))
    spans = [e for e in doc["traceEvents"] if e["ph"] == "X"]
    lanes: dict[int, list[tuple[int, int]]] = {}
    for e in spans:
        lanes.setdefault(e["tid"], []).append((e["ts"], e["ts"] + e["dur"]))
    for ivs in lanes.values():  # no overlap within a lane
        ivs.sort()
        assert all(a[1] <= b[0] for a, b in pairwise(ivs))
    points = sorted({s for s, _ in intervals})
    peak = max(sum(1 for s, d in intervals if s <= p < s + d) for p in points)
    assert len(lanes) == peak
