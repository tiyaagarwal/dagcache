"""Pure glob matching must agree with on-disk expansion (expand_globs)."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dagcache.globmatch import covers, covers_any
from dagcache.hashing import expand_globs


@pytest.mark.parametrize(
    ("pattern", "path", "expected"),
    [
        ("src/a.txt", "src/a.txt", True),
        ("src/a.txt", "src/a.txt.bak", False),
        ("src/*.txt", "src/a.txt", True),
        ("src/*.txt", "src/sub/a.txt", False),
        ("src", "src/sub/deep/a.txt", True),
        ("src/*", "src/sub/deep/a.txt", True),
        ("src/**/*.py", "src/x.py", True),
        ("src/**/*.py", "src/a/b/x.py", True),
        ("src/**/*.py", "lib/x.py", False),
        ("**", "anything/at/all", True),
        ("docs/**", "docs/x", True),
        ("?.c", "a.c", True),
        ("?.c", "ab.c", False),
        ("[ab].c", "b.c", True),
        ("[!ab].c", "b.c", False),
        ("[!ab].c", "c.c", True),
        ("a[.c", "a[.c", True),
        ("*.txt", ".hidden.txt", True),
        ("./src/a", "src/a", True),
        ("a+b(c)", "a+b(c)", True),
    ],
)
def test_examples(pattern: str, path: str, expected: bool) -> None:
    assert covers(pattern, path) is expected


def test_covers_any() -> None:
    assert covers_any(["x", "src/*"], "src/a")
    assert not covers_any([], "src/a")


segment = st.sampled_from(["a", "b", "ab", "a.txt", "b.py", ".h"])
file_path = st.lists(segment, min_size=1, max_size=3).map("/".join)
pattern_segment = st.sampled_from(["a", "b", "*", "?", "*.txt", "a*", "[ab]", "[!a]", "**"])
pattern = st.lists(pattern_segment, min_size=1, max_size=3).map("/".join)


@settings(max_examples=150, deadline=None)
@given(files=st.lists(file_path, min_size=1, max_size=8, unique=True), pat=pattern)
def test_agrees_with_expand_globs(files: list[str], pat: str) -> None:
    with TemporaryDirectory() as d:
        root = Path(d)
        created = []
        for f in files:
            p = root / f
            # Skip paths that collide with an existing file/dir of the other kind.
            if any((root / q).is_file() for q in _ancestors(f)) or p.is_dir():
                continue
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("x")
            created.append(f)
        on_disk = set(expand_globs(root, [pat]))
        pure = {f for f in created if covers(pat, f)}
        assert pure == on_disk, (pat, created)


def _ancestors(path: str) -> list[str]:
    parts = path.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts))]
