import json
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.action_cache import ActionCache, Manifest, ManifestError, OutputEntry

D1 = "1" * 64
D2 = "2" * 64
FP = "f" * 64


def sample() -> Manifest:
    return Manifest(
        outputs=(
            OutputEntry(path="build/a.o", digest=D1, executable=False, size=10),
            OutputEntry(path="bin/tool", digest=D2, executable=True, size=20),
        ),
        stdout_digest=D1,
        stderr_digest=D2,
        exit_code=0,
        duration_s=1.25,
    )


def test_roundtrip(tmp_path: Path) -> None:
    ac = ActionCache(tmp_path)
    assert ac.get(FP) is None
    ac.put(FP, sample())
    assert ac.get(FP) == sample()
    assert ac.fingerprints() == [FP]
    assert (tmp_path / "ff" / f"{FP}.json").is_file()


def test_blob_digests(tmp_path: Path) -> None:
    assert sample().blob_digests() == {D1, D2}


def test_put_overwrites_and_delete(tmp_path: Path) -> None:
    ac = ActionCache(tmp_path)
    ac.put(FP, sample())
    other = Manifest(outputs=(), stdout_digest=D1, stderr_digest=D1, exit_code=0,
                     duration_s=0)
    ac.put(FP, other)
    assert ac.get(FP) == other
    assert ac.delete(FP)
    assert not ac.delete(FP)
    assert ac.get(FP) is None
    assert ActionCache(tmp_path / "missing").fingerprints() == []


def test_rejects_bad_fingerprint(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        ActionCache(tmp_path).put("../escape", sample())


@pytest.mark.parametrize(
    "raw",
    [
        "{not json",
        "\xff\xfe",
        "[]",
        "{}",
        '{"version": 99}',
    ],
)
def test_garbage_on_disk_is_a_miss(tmp_path: Path, raw: str) -> None:
    ac = ActionCache(tmp_path)
    p = tmp_path / "ff" / f"{FP}.json"
    p.parent.mkdir()
    p.write_bytes(raw.encode("latin-1"))
    assert ac.get(FP) is None


def _mutated(**changes: Any) -> dict[str, Any]:
    data = sample().to_json()
    data.update(changes)
    return data


def _output(**changes: Any) -> dict[str, Any]:
    o: dict[str, Any] = {"path": "x", "digest": D1, "executable": False, "size": 1}
    o.update(changes)
    return o


@pytest.mark.parametrize(
    "data",
    [
        _mutated(stdout="nothex"),
        _mutated(stderr=5),
        _mutated(exit_code="0"),
        _mutated(exit_code=True),
        _mutated(duration_s=-1),
        _mutated(duration_s="1"),
        _mutated(outputs=["x"]),
        _mutated(outputs=[_output(path="/etc/passwd")]),
        _mutated(outputs=[_output(path="../up")]),
        _mutated(outputs=[_output(path="a/../../up")]),
        _mutated(outputs=[_output(path="")]),
        _mutated(outputs=[_output(executable=1)]),
        _mutated(outputs=[_output(size=-1)]),
        _mutated(outputs=[_output(size=1.5)]),
        _mutated(outputs=[_output(digest="zz")]),
        _mutated(outputs=[_output(), _output()]),
        _mutated(outputs=None),
    ],
)
def test_invalid_manifests_are_rejected(data: dict[str, Any]) -> None:
    with pytest.raises(ManifestError):
        Manifest.from_json(data)


def test_tampered_manifest_with_path_traversal_is_a_miss(tmp_path: Path) -> None:
    ac = ActionCache(tmp_path)
    ac.put(FP, sample())
    p = tmp_path / "ff" / f"{FP}.json"
    data = json.loads(p.read_text())
    data["outputs"][0]["path"] = "../../outside"
    p.write_text(json.dumps(data))
    assert ac.get(FP) is None


def test_dotdot_inside_a_name_is_allowed() -> None:
    m = Manifest.from_json(_mutated(outputs=[_output(path="dist/app..min.js")]))
    assert m.outputs[0].path == "dist/app..min.js"


_paths = st.lists(
    st.text(alphabet="abcxyz_.-", min_size=1, max_size=8).filter(lambda s: s not in {".", ".."}),
    min_size=1,
    max_size=3,
).map("/".join)


@settings(max_examples=60)
@given(
    st.dictionaries(_paths, st.tuples(st.booleans(), st.integers(0, 2**40)), max_size=6),
    st.integers(-255, 255),
    st.floats(0, 1e6, allow_nan=False),
)
def test_json_roundtrip_property(
    outs: dict[str, tuple[bool, int]], code: int, duration: float
) -> None:
    m = Manifest(
        outputs=tuple(
            OutputEntry(path=p, digest=D1, executable=x, size=s) for p, (x, s) in outs.items()
        ),
        stdout_digest=D1,
        stderr_digest=D2,
        exit_code=code,
        duration_s=duration,
    )
    assert Manifest.from_json(json.loads(json.dumps(m.to_json()))) == m


def test_output_key_ignores_logs_and_timing_but_not_outputs() -> None:
    d1, d2 = "1" * 64, "2" * 64
    base = Manifest((OutputEntry("a", d1, False, 1), OutputEntry("b", d2, True, 1)),
                    d1, d1, 0, 1.0)
    same = Manifest((OutputEntry("b", d2, True, 1), OutputEntry("a", d1, False, 1)),
                    d2, d2, 0, 9.0)
    assert base.output_key() == same.output_key()
    for outs in [
        (OutputEntry("a", d2, False, 1), OutputEntry("b", d2, True, 1)),  # content
        (OutputEntry("a", d1, True, 1), OutputEntry("b", d2, True, 1)),  # mode
        (OutputEntry("c", d1, False, 1), OutputEntry("b", d2, True, 1)),  # path
        (OutputEntry("a", d1, False, 1),),  # missing output
    ]:
        assert Manifest(outs, d1, d1, 0, 1.0).output_key() != base.output_key()
