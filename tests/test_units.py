import pytest

from dagcache.units import format_size, parse_duration, parse_size


@pytest.mark.parametrize(
    ("text", "expected"),
    [("0", 0), ("1048576", 1 << 20), ("1k", 1024), ("500M", 500 << 20), ("2GiB", 2 << 30),
     ("1.5G", 3 << 29), (" 3 MB ", 3 << 20), ("1T", 1 << 40), ("7b", 7)],
)
def test_parse_size(text: str, expected: int) -> None:
    assert parse_size(text) == expected


@pytest.mark.parametrize("text", ["", "-1", "M", "5X", "1Mi", "1e3", "ten"])
def test_parse_size_rejects(text: str) -> None:
    with pytest.raises(ValueError):
        parse_size(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [("90", 90), ("90s", 90), ("30m", 1800), ("12h", 43200), ("7d", 604800),
     ("2w", 1209600), ("0.5h", 1800)],
)
def test_parse_duration(text: str, expected: float) -> None:
    assert parse_duration(text) == expected


@pytest.mark.parametrize("text", ["", "-5s", "5y", "h"])
def test_parse_duration_rejects(text: str) -> None:
    with pytest.raises(ValueError):
        parse_duration(text)


@pytest.mark.parametrize(
    ("n", "expected"),
    [(0, "0 B"), (1023, "1023 B"), (1024, "1.0 KiB"), (5 << 20, "5.0 MiB"),
     (3 << 40, "3072.0 GiB")],
)
def test_format_size(n: int, expected: str) -> None:
    assert format_size(n) == expected
