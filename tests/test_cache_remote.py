"""Two-tier cache: local misses fall back to the remote, builds write through."""

import socket
from collections.abc import Iterator
from pathlib import Path

import pytest

from dagcache.cache import LocalCache
from dagcache.config import parse_config
from dagcache.remote import RemoteCache, RemoteError
from dagcache.remote_server import RemoteCacheServer
from dagcache.scheduler import Executor, Options, Status

FP = "b" * 64


@pytest.fixture
def server(tmp_path: Path) -> Iterator[RemoteCacheServer]:
    srv = RemoteCacheServer(tmp_path / "remote")
    srv.start_background()
    yield srv
    srv.shutdown()
    srv.server_close()


def make_project(root: Path, content: bytes = b"payload") -> Path:
    (root / "out").mkdir(parents=True)
    (root / "out/x.bin").write_bytes(content)
    return root


def store(cache: LocalCache, ws: Path) -> None:
    cache.store(FP, ws, ["out/*"], stdout=b"so", stderr=b"se", exit_code=0, duration_s=0.1)


def test_store_writes_through_and_other_machine_restores(
    tmp_path: Path, server: RemoteCacheServer
) -> None:
    a = make_project(tmp_path / "a")
    ca = LocalCache.for_project(a, remote=RemoteCache(server.url))
    store(ca, a)
    assert ca.stats.remote_uploads == 1
    assert server.ac.get(FP) is not None

    b = tmp_path / "b"
    b.mkdir()
    cb = LocalCache.for_project(b, remote=RemoteCache(server.url))
    hit = cb.restore(FP, b, ["out/*"])
    assert hit is not None and hit.stdout == b"so"
    assert (b / "out/x.bin").read_bytes() == b"payload"
    assert (cb.stats.remote_hits, cb.stats.hits, cb.stats.misses) == (1, 1, 0)
    # Now local: a second restore does not need the remote.
    cb.remote = None
    assert cb.restore(FP, b, ["out/*"]) is not None


def test_read_only_remote_does_not_upload(tmp_path: Path, server: RemoteCacheServer) -> None:
    a = make_project(tmp_path / "a")
    cache = LocalCache.for_project(a, remote=RemoteCache(server.url), remote_write=False)
    store(cache, a)
    assert cache.stats.remote_uploads == 0
    assert server.ac.get(FP) is None


def test_remote_miss_is_a_plain_miss(tmp_path: Path, server: RemoteCacheServer) -> None:
    cache = LocalCache(tmp_path / "c", remote=RemoteCache(server.url))
    assert cache.restore(FP, tmp_path) is None
    assert (cache.stats.misses, cache.stats.remote_errors) == (1, 0)


def test_remote_that_lost_a_blob_is_a_miss(tmp_path: Path, server: RemoteCacheServer) -> None:
    a = make_project(tmp_path / "a", b"lost soon")
    store(LocalCache.for_project(a, remote=RemoteCache(server.url)), a)
    manifest = server.ac.get(FP)
    assert manifest is not None
    server.cas.delete(manifest.outputs[0].digest)
    cache = LocalCache(tmp_path / "c", remote=RemoteCache(server.url))
    assert cache.restore(FP, tmp_path / "ws") is None
    assert cache.ac.get(FP) is None  # nothing half-imported


def test_circuit_breaker_disables_unreachable_remote(tmp_path: Path) -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    cache = LocalCache(tmp_path / "c", remote=RemoteCache(f"http://127.0.0.1:{port}",
                                                          timeout=0.5), max_remote_errors=2)
    for _ in range(5):
        assert cache.restore(FP, tmp_path) is None
    assert cache.stats.remote_errors == 2
    assert cache.remote_disabled_reason is not None
    assert cache.stats.misses == 5


def test_errors_must_be_consecutive_to_trip_breaker(
    tmp_path: Path, server: RemoteCacheServer
) -> None:
    cache = LocalCache(tmp_path / "c", remote=RemoteCache(server.url), max_remote_errors=2)
    cache._remote_failed(RemoteError("transient"))
    assert cache.restore(FP, tmp_path) is None  # a clean round trip resets the count
    cache._remote_failed(RemoteError("transient"))
    assert cache.remote_disabled_reason is None
    cache._remote_failed(RemoteError("down"))
    assert cache.remote_disabled_reason == "down"


def test_upload_skips_blobs_the_remote_has(tmp_path: Path, server: RemoteCacheServer) -> None:
    a = make_project(tmp_path / "a")
    cache = LocalCache.for_project(a, remote=RemoteCache(server.url))
    store(cache, a)
    before = {d: server.cas.path_for(d).stat().st_mtime_ns for d in server.cas.digests()}
    cache.store("c" * 64, a, ["out/*"], stdout=b"so", stderr=b"se", exit_code=0,
                duration_s=0.1)
    after = {d: server.cas.path_for(d).stat().st_mtime_ns for d in server.cas.digests()}
    assert before == after
    assert server.ac.get("c" * 64) is not None


CONFIG = """
[task.gen]
cmd = "tr a-z A-Z < in.txt > gen.txt"
inputs = ["in.txt"]
outputs = ["gen.txt"]

[task.use]
cmd = "cat gen.txt gen.txt > use.txt"
inputs = ["gen.txt"]
outputs = ["use.txt"]
deps = ["gen"]
"""


def test_second_checkout_builds_nothing(tmp_path: Path, server: RemoteCacheServer) -> None:
    reports = []
    for name in ("ci-1", "ci-2"):
        root = tmp_path / name
        root.mkdir()
        (root / "in.txt").write_text("abc\n")
        cfg = parse_config(CONFIG, root)
        cache = LocalCache.for_project(root, remote=RemoteCache(server.url))
        reports.append((Executor(cfg, cache, Options(jobs=2)).run(), cache))
        assert (root / "use.txt").read_text() == "ABC\nABC\n"
    first, second = reports
    assert first[0].names(Status.BUILT) == ["gen", "use"]
    assert second[0].names(Status.CACHED) == ["gen", "use"]
    assert second[1].stats.remote_hits == 2
