import os
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dagcache.config import Task
from dagcache.hashing import (
    digest_inputs,
    expand_globs,
    file_signature,
    fingerprint,
    hash_bytes,
    hash_file,
)


def write(root: Path, rel: str, text: str = "x") -> Path:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    return p


def test_hash_file_matches_hash_bytes(tmp_path: Path) -> None:
    data = b"hello" * 500_000  # spans several read chunks
    p = tmp_path / "f"
    p.write_bytes(data)
    assert hash_file(p) == hash_bytes(data)


def test_globs_are_sorted_relative_and_posix(tmp_path: Path) -> None:
    write(tmp_path, "src/b.c")
    write(tmp_path, "src/a.c")
    write(tmp_path, "src/deep/c.c")
    write(tmp_path, "src/readme.md")
    assert expand_globs(tmp_path, ["src/*.c"]) == ["src/a.c", "src/b.c"]
    assert expand_globs(tmp_path, ["src/**/*.c"]) == ["src/a.c", "src/b.c", "src/deep/c.c"]


def test_directory_pattern_includes_all_files_and_dedups(tmp_path: Path) -> None:
    write(tmp_path, "d/a")
    write(tmp_path, "d/e/b")
    assert expand_globs(tmp_path, ["d", "d/a"]) == ["d/a", "d/e/b"]


def test_cache_dir_is_excluded(tmp_path: Path) -> None:
    write(tmp_path, "a")
    write(tmp_path, ".dagcache/blob")
    assert expand_globs(tmp_path, ["**/*", "*"]) == ["a"]


def test_symlink_escaping_root_is_rejected(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    write(outside, "secret")
    root = tmp_path / "root"
    root.mkdir()
    os.symlink(outside / "secret", root / "link")
    with pytest.raises(ValueError, match="outside the project root"):
        expand_globs(root, ["link"])


def test_internal_symlink_is_allowed(tmp_path: Path) -> None:
    write(tmp_path, "real", "data")
    os.symlink(tmp_path / "real", tmp_path / "alias")
    assert expand_globs(tmp_path, ["alias"]) == ["alias"]


def test_missing_pattern_matches_nothing(tmp_path: Path) -> None:
    assert expand_globs(tmp_path, ["nope/*"]) == []


def test_signature_includes_executable_bit(tmp_path: Path) -> None:
    p = write(tmp_path, "s.sh", "echo")
    before = file_signature(p)
    p.chmod(0o755)
    assert file_signature(p) != before
    assert file_signature(p).split(":")[0] == before.split(":")[0]


def test_digest_inputs_changes_with_content(tmp_path: Path) -> None:
    write(tmp_path, "a", "1")
    d1 = digest_inputs(tmp_path, ["a"])
    write(tmp_path, "a", "2")
    assert digest_inputs(tmp_path, ["a"]) != d1


BASE = Task(name="t", cmd="echo hi", outputs=("o",), env=(("A", "1"),))


def fp(
    task: Task = BASE, inputs: dict[str, str] | None = None, deps: dict[str, str] | None = None
) -> str:
    return fingerprint(task, inputs or {"a": "h1"}, deps or {"d": "f1"})


def test_fingerprint_is_stable() -> None:
    assert fp() == fp()


@pytest.mark.parametrize(
    "variant",
    [
        Task(name="t", cmd="echo bye", outputs=("o",), env=(("A", "1"),)),
        Task(name="t", cmd="echo hi", outputs=("o2",), env=(("A", "1"),)),
        Task(name="t", cmd="echo hi", outputs=("o",), env=(("A", "2"),)),
        Task(name="t", cmd="echo hi", outputs=("o",), env=()),
    ],
)
def test_fingerprint_sensitive_to_definition(variant: Task) -> None:
    assert fp(variant) != fp()


def test_fingerprint_sensitive_to_inputs_and_deps() -> None:
    assert fp(inputs={"a": "h2"}) != fp()
    assert fp(inputs={"b": "h1"}) != fp()
    assert fp(deps={"d": "f2"}) != fp()
    assert fp(deps={"e": "f1"}) != fp()


def test_fingerprint_ignores_name_and_ordering() -> None:
    renamed = Task(name="other", cmd="echo hi", outputs=("o",), env=(("A", "1"),))
    assert fp(renamed) == fp()
    assert fingerprint(BASE, {"a": "1", "b": "2"}, {}) == fingerprint(
        BASE, {"b": "2", "a": "1"}, {}
    )


def test_fingerprint_field_boundaries_do_not_collide() -> None:
    a = fingerprint(Task(name="t", cmd="ab"), {"c": "d"}, {})
    b = fingerprint(Task(name="t", cmd="a"), {"bc": "d"}, {})
    assert a != b


@given(
    st.dictionaries(st.text(min_size=1, max_size=6), st.text(max_size=6), max_size=5),
    st.dictionaries(st.text(min_size=1, max_size=6), st.text(max_size=6), max_size=5),
)
def test_fingerprint_injective_on_inputs(a: dict[str, str], b: dict[str, str]) -> None:
    t = Task(name="t", cmd="c")
    assert (fingerprint(t, a, {}) == fingerprint(t, b, {})) == (a == b)
