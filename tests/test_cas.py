import hashlib
import threading
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.cas import ContentStore, CorruptBlobError, MissingBlobError


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_put_bytes_is_content_addressed(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    d = store.put_bytes(b"hello")
    assert d == sha(b"hello")
    assert store.path_for(d) == tmp_path / "cas" / d[:2] / d
    assert store.read_bytes(d) == b"hello"


def test_put_is_deduplicated(tmp_path: Path) -> None:
    store = ContentStore(tmp_path)
    a = store.put_bytes(b"same")
    src = tmp_path / "src.txt"
    src.write_bytes(b"same")
    b = store.put_file(src)
    assert a == b
    assert store.stats().blobs == 1
    assert store.stats().bytes == 4


def test_put_file_streams_large_files(tmp_path: Path) -> None:
    data = bytes(range(256)) * 20_000  # ~5 MB, several chunks
    src = tmp_path / "big"
    src.write_bytes(data)
    store = ContentStore(tmp_path / "cas")
    d = store.put_file(src)
    assert d == sha(data)
    assert store.verify(d)


def test_no_temp_files_are_left_behind(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    store.put_bytes(b"x")
    src = tmp_path / "f"
    src.write_bytes(b"y")
    store.put_file(src)
    store.put_file(src)
    assert list((tmp_path / "cas").rglob(".incoming-*")) == []


def test_put_file_cleans_up_on_read_error(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    with pytest.raises(FileNotFoundError):
        store.put_file(tmp_path / "does-not-exist")
    assert list((tmp_path / "cas").rglob(".incoming-*")) == []


def test_missing_blob(tmp_path: Path) -> None:
    store = ContentStore(tmp_path)
    d = sha(b"absent")
    assert not store.has(d)
    assert not store.verify(d)
    with pytest.raises(MissingBlobError):
        store.read_bytes(d)
    with pytest.raises(MissingBlobError):
        store.copy_to(d, tmp_path / "out")


def test_rejects_non_digests(tmp_path: Path) -> None:
    store = ContentStore(tmp_path)
    for bad in ["", "abc", "../" + "a" * 61, "A" * 64]:
        with pytest.raises(ValueError):
            store.path_for(bad)


def test_corruption_is_detected(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    d = store.put_bytes(b"original")
    store.path_for(d).write_bytes(b"tampered")
    assert store.has(d)
    assert not store.verify(d)
    with pytest.raises(CorruptBlobError):
        store.read_bytes(d)
    assert store.read_bytes(d, verify=False) == b"tampered"


def test_copy_to_refuses_corrupt_blob_and_leaves_dest_untouched(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    d = store.put_bytes(b"original")
    store.path_for(d).write_bytes(b"tampered")
    dest = tmp_path / "ws" / "out.txt"
    dest.parent.mkdir()
    dest.write_bytes(b"previous")
    with pytest.raises(CorruptBlobError):
        store.copy_to(d, dest)
    assert dest.read_bytes() == b"previous"
    assert sorted(p.name for p in dest.parent.iterdir()) == ["out.txt"]


def test_copy_to_creates_parents_and_overwrites(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    d = store.put_bytes(b"new")
    dest = tmp_path / "a" / "b" / "c.txt"
    store.copy_to(d, dest)
    assert dest.read_bytes() == b"new"
    store.copy_to(store.put_bytes(b"newer"), dest)
    assert dest.read_bytes() == b"newer"


def test_delete_digests_and_clear(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    assert list(store.digests()) == []
    ds = sorted(store.put_bytes(bytes([i])) for i in range(5))
    (tmp_path / "cas" / "tmp").mkdir(exist_ok=True)
    (tmp_path / "cas" / ds[0][:2] / "stray").write_text("ignored")
    assert list(store.digests()) == ds
    assert store.delete(ds[0])
    assert not store.delete(ds[0])
    assert store.stats().blobs == 4
    store.clear()
    assert store.stats().blobs == 0


def test_concurrent_writers_of_same_content(tmp_path: Path) -> None:
    store = ContentStore(tmp_path / "cas")
    payload = b"z" * 100_000
    results: list[str] = []

    def worker() -> None:
        results.append(store.put_bytes(payload))

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert set(results) == {sha(payload)}
    assert store.stats().blobs == 1
    assert store.verify(sha(payload))


@settings(max_examples=50, deadline=None)
@given(st.lists(st.binary(max_size=2048), max_size=12))
def test_roundtrip_property(tmp_path_factory: pytest.TempPathFactory, blobs: list[bytes]) -> None:
    store = ContentStore(tmp_path_factory.mktemp("cas"))
    digests = [store.put_bytes(b) for b in blobs]
    for b, d in zip(blobs, digests, strict=True):
        assert store.read_bytes(d) == b
    distinct = set(blobs)
    assert store.stats().blobs == len(distinct)
    assert store.stats().bytes == sum(len(b) for b in distinct)
