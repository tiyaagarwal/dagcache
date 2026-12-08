import os
from pathlib import Path

import pytest

from dagcache.action_cache import OutputEntry
from dagcache.cas import ContentStore, CorruptBlobError, MissingBlobError
from dagcache.outputs import capture_outputs, restore_outputs


def write(root: Path, rel: str, data: bytes, *, exe: bool = False) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)
    p.chmod(0o755 if exe else 0o644)


def snapshot(root: Path) -> dict[str, tuple[bytes, bool]]:
    out = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            out[p.relative_to(root).as_posix()] = (p.read_bytes(), os.access(p, os.X_OK))
    return out


@pytest.fixture
def store(tmp_path: Path) -> ContentStore:
    return ContentStore(tmp_path / "cas")


def test_capture_describes_outputs(tmp_path: Path, store: ContentStore) -> None:
    ws = tmp_path / "ws"
    write(ws, "dist/app.js", b"js")
    write(ws, "dist/run.sh", b"#!/bin/sh\n", exe=True)
    write(ws, "src/ignored.txt", b"not an output")
    entries = capture_outputs(ws, ["dist"], store)
    assert [(e.path, e.executable, e.size) for e in entries] == [
        ("dist/app.js", False, 2),
        ("dist/run.sh", True, 10),
    ]
    assert all(store.verify(e.digest) for e in entries)


def test_capture_then_restore_roundtrips_content_and_modes(
    tmp_path: Path, store: ContentStore
) -> None:
    ws = tmp_path / "ws"
    write(ws, "out/a.txt", b"alpha")
    write(ws, "out/nested/b.bin", bytes(range(256)))
    write(ws, "out/tool", b"#!/bin/sh\necho hi\n", exe=True)
    before = snapshot(ws)
    entries = capture_outputs(ws, ["out/**/*"], store)

    fresh = tmp_path / "fresh"
    fresh.mkdir()
    restore_outputs(fresh, entries, store)
    assert snapshot(fresh) == before


def test_restore_overwrites_modified_outputs_and_fixes_modes(
    tmp_path: Path, store: ContentStore
) -> None:
    ws = tmp_path / "ws"
    write(ws, "out/tool", b"good", exe=True)
    entries = capture_outputs(ws, ["out/*"], store)
    write(ws, "out/tool", b"edited by hand", exe=False)
    restore_outputs(ws, entries, store)
    assert snapshot(ws) == {"out/tool": (b"good", True)}


def test_restore_removes_stale_outputs(tmp_path: Path, store: ContentStore) -> None:
    ws = tmp_path / "ws"
    write(ws, "dist/keep.js", b"k")
    entries = capture_outputs(ws, ["dist/*"], store)
    write(ws, "dist/old-chunk.js", b"from a previous build")
    write(ws, "src/main.js", b"not matched by output patterns")
    restore_outputs(ws, entries, store, patterns=["dist/*"])
    assert sorted(snapshot(ws)) == ["dist/keep.js", "src/main.js"]


def test_corrupt_blob_leaves_workspace_untouched(tmp_path: Path, store: ContentStore) -> None:
    ws = tmp_path / "ws"
    write(ws, "out/a", b"aaa")
    write(ws, "out/b", b"bbb")
    entries = capture_outputs(ws, ["out/*"], store)
    write(ws, "out/a", b"local-a")
    write(ws, "out/b", b"local-b")
    write(ws, "out/stale", b"s")
    store.path_for(entries[1].digest).write_bytes(b"rot")  # corrupt out/b's blob
    before = snapshot(ws)
    with pytest.raises(CorruptBlobError):
        restore_outputs(ws, entries, store, patterns=["out/*"])
    assert snapshot(ws) == before


def test_missing_blob_leaves_workspace_untouched(tmp_path: Path, store: ContentStore) -> None:
    ws = tmp_path / "ws"
    write(ws, "out/a", b"aaa")
    write(ws, "out/b", b"bbb")
    entries = capture_outputs(ws, ["out/*"], store)
    store.delete(entries[1].digest)
    before = snapshot(ws)
    with pytest.raises(MissingBlobError):
        restore_outputs(ws, entries, store)
    assert snapshot(ws) == before


def test_restore_refuses_to_write_through_symlinked_dir(
    tmp_path: Path, store: ContentStore
) -> None:
    ws = tmp_path / "ws"
    outside = tmp_path / "outside"
    ws.mkdir()
    outside.mkdir()
    (ws / "out").symlink_to(outside, target_is_directory=True)
    entry = OutputEntry(path="out/x", digest=store.put_bytes(b"x"), executable=False, size=1)
    with pytest.raises(ValueError, match="outside"):
        restore_outputs(ws, [entry], store)
    assert list(outside.iterdir()) == []


def test_empty_output_set(tmp_path: Path, store: ContentStore) -> None:
    ws = tmp_path / "ws"
    ws.mkdir()
    assert capture_outputs(ws, ["nothing/*"], store) == ()
    restore_outputs(ws, (), store)
    assert snapshot(ws) == {}
