"""Cache garbage collection: age, LRU size budget with shared blobs, grace, dry runs."""

import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.action_cache import ActionCache, Manifest, OutputEntry
from dagcache.cas import ContentStore
from dagcache.gc import collect

NOW = 2_000_000_000.0
OLD = NOW - 10 * 86400  # well past the grace period


def fp(i: int) -> str:
    return f"{i:064x}"


def add_entry(root: Path, i: int, blobs: list[bytes], used: float) -> Manifest:
    cas, ac = ContentStore(root / "cas"), ActionCache(root / "ac")
    outs = []
    for k, b in enumerate(blobs):
        d = cas.put_bytes(b)
        os.utime(cas.path_for(d), (OLD, OLD))
        outs.append(OutputEntry(f"o{k}", d, False, len(b)))
    empty = cas.put_bytes(b"")
    os.utime(cas.path_for(empty), (OLD, OLD))
    m = Manifest(tuple(outs), empty, empty, 0, 0.1)
    ac.put(fp(i), m)
    os.utime(ac._path(fp(i)), (used, used))
    return m


def blob(tag: str, size: int = 100) -> bytes:
    return (tag * size).encode()[:size]


def test_empty_or_missing_cache(tmp_path: Path) -> None:
    r = collect(tmp_path / "nothing", max_bytes=0, now=NOW)
    assert (r.entries_before, r.blobs_removed, r.bytes_freed) == (0, 0, 0)


def test_no_limits_only_removes_orphans(tmp_path: Path) -> None:
    add_entry(tmp_path, 1, [blob("a")], NOW)
    orphan = ContentStore(tmp_path / "cas").put_bytes(blob("o"))
    os.utime(ContentStore(tmp_path / "cas").path_for(orphan), (OLD, OLD))
    r = collect(tmp_path, now=NOW)
    assert r.entries_removed == [] and r.blobs_removed == 1 and r.bytes_freed == 100
    assert not ContentStore(tmp_path / "cas").has(orphan)


def test_max_age_drops_stale_entries(tmp_path: Path) -> None:
    add_entry(tmp_path, 1, [blob("a")], NOW - 3600)
    add_entry(tmp_path, 2, [blob("b")], NOW - 30 * 86400)
    r = collect(tmp_path, max_age_s=7 * 86400, now=NOW)
    assert r.entries_removed == [fp(2)]
    assert ActionCache(tmp_path / "ac").fingerprints() == [fp(1)]
    assert r.bytes_freed == 100


def test_lru_respects_shared_blobs(tmp_path: Path) -> None:
    shared = blob("s")
    add_entry(tmp_path, 1, [blob("a"), shared], NOW - 300)  # oldest
    add_entry(tmp_path, 2, [blob("b"), shared], NOW - 200)
    add_entry(tmp_path, 3, [blob("c")], NOW - 100)  # newest
    # Reachable: a, b, c, s = 400 bytes. Evicting #1 frees only "a" (s is shared).
    r = collect(tmp_path, max_bytes=300, now=NOW)
    assert r.entries_removed == [fp(1)]
    assert r.bytes_kept == 300 and r.bytes_freed == 100
    r = collect(tmp_path, max_bytes=150, now=NOW)
    assert r.entries_removed == [fp(2)]  # frees b and s; c (100) fits
    assert ActionCache(tmp_path / "ac").fingerprints() == [fp(3)]


def test_zero_budget_empties_cache(tmp_path: Path) -> None:
    for i in range(3):
        add_entry(tmp_path, i, [blob(str(i))], NOW - i)
    r = collect(tmp_path, max_bytes=0, now=NOW)
    assert r.entries_kept == 0
    assert list(ContentStore(tmp_path / "cas").digests()) == []


def test_grace_period_protects_young_orphans(tmp_path: Path) -> None:
    cas = ContentStore(tmp_path / "cas")
    young = cas.put_bytes(b"in flight")
    os.utime(cas.path_for(young), (NOW - 10, NOW - 10))
    r = collect(tmp_path, max_bytes=0, now=NOW)
    assert cas.has(young) and r.blobs_removed == 0 and r.bytes_kept == len(b"in flight")


def test_dry_run_changes_nothing(tmp_path: Path) -> None:
    add_entry(tmp_path, 1, [blob("a")], NOW - 100)
    add_entry(tmp_path, 2, [blob("b")], NOW)
    before = sorted(p for p in tmp_path.rglob("*"))
    r = collect(tmp_path, max_bytes=100, now=NOW, dry_run=True)
    assert r.dry_run and r.entries_removed == [fp(1)] and r.blobs_removed == 1
    assert sorted(p for p in tmp_path.rglob("*")) == before


def test_malformed_manifest_is_collected(tmp_path: Path) -> None:
    add_entry(tmp_path, 1, [blob("a")], NOW)
    bad = ActionCache(tmp_path / "ac")._path(fp(9))
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_text("{garbage")
    r = collect(tmp_path, now=NOW)
    assert r.entries_removed == [fp(9)] and not bad.exists()


def test_abandoned_temp_files_are_swept(tmp_path: Path) -> None:
    add_entry(tmp_path, 1, [blob("a")], NOW)
    old = tmp_path / "cas/tmp/.incoming-old"
    new = tmp_path / "ac/00/.incoming-new"
    for p, t in ((old, OLD), (new, NOW)):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")
        os.utime(p, (t, t))
    r = collect(tmp_path, now=NOW)
    assert r.temp_files_removed == 1 and not old.exists() and new.exists()


def test_negative_limits_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        collect(tmp_path, max_bytes=-1)
    with pytest.raises(ValueError):
        collect(tmp_path, max_age_s=-1)


entry_spec = st.tuples(
    st.lists(st.integers(0, 7), min_size=1, max_size=3, unique=True),  # blob ids
    st.integers(0, 1000),  # seconds since last use
)


@settings(max_examples=60, deadline=None)
@given(specs=st.lists(entry_spec, min_size=1, max_size=6), budget=st.integers(0, 1200))
def test_gc_invariants(specs: list[tuple[list[int], int]], budget: int) -> None:
    with TemporaryDirectory() as d:
        root = Path(d)
        ages = {}
        for i, (ids, age) in enumerate(specs):
            add_entry(root, i, [blob(chr(65 + b), 50 + 10 * b) for b in ids], NOW - age)
            ages[fp(i)] = (NOW - age, fp(i))
        r = collect(root, max_bytes=budget, now=NOW)
        cas, ac = ContentStore(root / "cas"), ActionCache(root / "ac")
        kept = ac.fingerprints()
        reachable: set[str] = set()
        for k in kept:
            m = ac.get(k)
            assert m is not None
            assert all(cas.has(x) for x in m.blob_digests())  # no dangling entries
            reachable |= m.blob_digests()
        size = sum(cas.path_for(x).stat().st_size for x in reachable)
        assert size <= budget and size == r.bytes_kept
        assert set(cas.digests()) == reachable  # no orphans survive (all are old)
        # LRU: every evicted entry was used no later than every kept entry.
        if kept and r.entries_removed:
            assert max(ages[f] for f in r.entries_removed) < min(ages[f] for f in kept)
