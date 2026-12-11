from dagcache.graph import Graph
from dagcache.render import to_dot, to_mermaid

G = Graph({"a": (), "b": ("a",), "c": ("a",), "d": ("b", "c"), "x": ()})


def test_dot_contains_every_node_and_edge() -> None:
    out = to_dot(G)
    assert out.startswith("digraph dagcache {")
    for n in "abcdx":
        assert f'"{n}" [label="{n}"];' in out
    for a, b in [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")]:
        assert f'"{a}" -> "{b}";' in out
    assert out.count("->") == 4


def test_dot_restricted_to_target_closure() -> None:
    out = to_dot(G, ["b"])
    assert '"a"' in out and '"b"' in out
    assert '"d"' not in out and '"x"' not in out
    assert out.count("->") == 1


def test_dot_escapes_quotes_and_adds_labels() -> None:
    g = Graph({'we"ird': ()})
    out = to_dot(g, labels={'we"ird': "built"})
    assert '"we\\"ird" [label="we\\"ird\\nbuilt"];' in out


def test_dot_is_deterministic() -> None:
    assert to_dot(G) == to_dot(Graph(dict(reversed(list(G.deps.items())))))


def test_mermaid_uses_safe_ids_and_quoted_labels() -> None:
    g = Graph({"lib:core": (), "app.bin": ("lib:core",)})
    out = to_mermaid(g, labels={"app.bin": "cached"})
    assert out.splitlines()[0] == "flowchart LR"
    assert '  t0["lib:core"]' in out
    assert '  t1["app.bin<br/>cached"]' in out
    assert "  t0 --> t1" in out


def test_mermaid_escapes_double_quotes() -> None:
    out = to_mermaid(Graph({'q"': ()}))
    assert 't0["q#quot;"]' in out
