import os
from pathlib import Path

import pytest

from dagcache.action_cache import Manifest
from dagcache.cache import LocalCache
from dagcache.hashing import CACHE_DIR_NAME

FP = "a" * 64


def write(root: Path, rel: str, data: bytes) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)


@pytest.fixture
def ws(tmp_path: Path) -> Path:
    root = tmp_path / "proj"
    write(root, "out/a.txt", b"A")
    write(root, "out/b.txt", b"B")
    return root


def populate(cache: LocalCache, ws: Path) -> None:
    cache.store(FP, ws, ["out/*"], stdout=b"built\n", stderr=b"warn\n", exit_code=0,
                duration_s=0.5)


def test_for_project_uses_dot_dir(tmp_path: Path) -> None:
    assert LocalCache.for_project(tmp_path).directory == tmp_path / CACHE_DIR_NAME


def test_store_then_restore(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    for f in (ws / "out").iterdir():
        f.unlink()
    hit = cache.restore(FP, ws, ["out/*"])
    assert hit is not None
    assert hit.stdout == b"built\n" and hit.stderr == b"warn\n"
    assert hit.manifest.exit_code == 0
    assert (ws / "out/a.txt").read_bytes() == b"A"
    assert (ws / "out/b.txt").read_bytes() == b"B"
    assert (cache.stats.hits, cache.stats.misses, cache.stats.stores) == (1, 0, 1)


def test_unknown_fingerprint_is_a_miss(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    assert cache.restore(FP, ws) is None
    assert cache.stats.misses == 1


def test_corrupt_output_blob_is_evicted_and_missed(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    manifest = cache.ac.get(FP)
    assert manifest is not None
    bad = manifest.outputs[0].digest
    cache.cas.path_for(bad).write_bytes(b"bitrot")
    write(ws, "out/a.txt", b"local")
    assert cache.restore(FP, ws, ["out/*"]) is None
    assert (ws / "out/a.txt").read_bytes() == b"local"  # untouched
    assert cache.ac.get(FP) is None
    assert not cache.cas.has(bad)
    assert cache.stats.evicted_corrupt == 1
    # Re-running and storing again heals the cache.
    write(ws, "out/a.txt", b"A")
    populate(cache, ws)
    assert cache.restore(FP, ws, ["out/*"]) is not None


def test_corrupt_stdout_blob_is_a_miss(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    manifest = cache.ac.get(FP)
    assert manifest is not None
    cache.cas.path_for(manifest.stdout_digest).write_bytes(b"x")
    assert cache.restore(FP, ws) is None
    assert cache.ac.get(FP) is None


def test_missing_blob_is_detected_by_peek(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    manifest = cache.ac.get(FP)
    assert manifest is not None
    cache.cas.delete(manifest.outputs[1].digest)
    assert cache.peek(FP) is None
    assert cache.ac.get(FP) is None
    assert cache.restore(FP, ws) is None


def test_blob_deleted_between_peek_and_restore(
    ws: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    manifest = cache.ac.get(FP)
    assert manifest is not None
    victim = manifest.outputs[0].digest
    real_peek = cache.peek

    def racing_peek(fp: str) -> Manifest | None:
        m = real_peek(fp)
        cache.cas.delete(victim)  # simulates a concurrent gc
        return m

    monkeypatch.setattr(cache, "peek", racing_peek)
    assert cache.restore(FP, ws, ["out/*"]) is None
    assert cache.ac.get(FP) is None


def test_garbled_manifest_is_a_miss_not_an_error(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    (cache.directory / "ac" / FP[:2] / f"{FP}.json").write_text("{truncated")
    assert cache.restore(FP, ws) is None


def test_outputs_are_shared_between_fingerprints(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    before = cache.cas.stats()
    cache.store("b" * 64, ws, ["out/*"], stdout=b"built\n", stderr=b"warn\n", exit_code=0,
                duration_s=0.1)
    assert cache.cas.stats() == before
    assert cache.ac.fingerprints() == [FP, "b" * 64]


def test_cache_dir_is_never_captured_as_output(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    m = cache.store(FP, ws, ["*", "**/*"], stdout=b"", stderr=b"", exit_code=0, duration_s=0)
    assert all(not o.path.startswith(CACHE_DIR_NAME) for o in m.outputs)
    assert {o.path for o in m.outputs} == {"out/a.txt", "out/b.txt"}
    assert os.path.isdir(cache.directory)


def test_stats_bump_is_thread_safe() -> None:
    import threading

    from dagcache.cache import CacheStats

    stats = CacheStats()

    def work() -> None:
        for _ in range(2000):
            stats.bump("hits")

    threads = [threading.Thread(target=work) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert stats.hits == 16000


def test_hit_refreshes_last_used(ws: Path) -> None:
    cache = LocalCache.for_project(ws)
    populate(cache, ws)
    path = cache.ac._path(FP)
    os.utime(path, (1_000_000, 1_000_000))
    assert cache.ac.last_used(FP) == 1_000_000
    assert cache.restore(FP, ws, ["out/*"]) is not None
    used = cache.ac.last_used(FP)
    assert used is not None and used > 1_000_000


def test_touch_and_last_used_of_missing_entry(tmp_path: Path) -> None:
    cache = LocalCache(tmp_path)
    cache.ac.touch(FP)  # no error
    assert cache.ac.last_used(FP) is None
