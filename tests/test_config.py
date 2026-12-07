from pathlib import Path

import pytest

from dagcache.config import ConfigError, load_config, parse_config

ROOT = Path("/proj")


def test_parses_full_task() -> None:
    cfg = parse_config(
        """
[task.compile]
cmd = "cc -o out/a.o src/a.c"
inputs = ["src/*.c"]
outputs = ["out/a.o"]
env = { B = "2", A = "1" }
timeout = 30
description = "build"

[task.link]
cmd = "cc out/a.o"
deps = ["compile"]
""",
        ROOT,
    )
    compile_task = cfg.tasks["compile"]
    assert compile_task.env == (("A", "1"), ("B", "2"))  # sorted for stable hashing
    assert compile_task.timeout == 30.0
    assert cfg.tasks["link"].deps == ("compile",)
    assert cfg.root == ROOT


@pytest.mark.parametrize(
    ("text", "fragment"),
    [
        ("", "at least one"),
        ("[task.a]\n", "'cmd'"),
        ('[task.a]\ncmd = ""\n', "'cmd'"),
        ('[task.a]\ncmd = "x"\nbogus = 1\n', "unknown keys"),
        ('[task.a]\ncmd = "x"\ndeps = ["b"]\n', "unknown task"),
        ('[task.a]\ncmd = "x"\ndeps = ["a"]\n', "itself"),
        ('[task."bad name"]\ncmd = "x"\n', "invalid task name"),
        ('[task.a]\ncmd = "x"\ninputs = ["../x"]\n', "stay inside"),
        ('[task.a]\ncmd = "x"\noutputs = ["/abs"]\n', "stay inside"),
        ('[task.a]\ncmd = "x"\ninputs = ["x", "x"]\n', "duplicates"),
        ('[task.a]\ncmd = "x"\ninputs = "x"\n', "list of strings"),
        ('[task.a]\ncmd = "x"\nenv = { A = 1 }\n', "table of strings"),
        ('[task.a]\ncmd = "x"\ntimeout = 0\n', "positive"),
        ('[task.a]\ncmd = "x"\ntimeout = true\n', "positive"),
        ('[task.a]\ncmd = "x"\ndescription = 3\n', "description"),
        ("task = 5\n", "at least one"),
        ("[task]\na = 1\n", "must be a table"),
        ("[[[", "invalid TOML"),
    ],
)
def test_rejects_bad_config(text: str, fragment: str) -> None:
    with pytest.raises(ConfigError, match=fragment):
        parse_config(text, ROOT)


def test_load_config_roundtrip(tmp_path: Path) -> None:
    p = tmp_path / "dagcache.toml"
    p.write_text('[task.a]\ncmd = "true"\n')
    cfg = load_config(p)
    assert cfg.root == tmp_path.resolve()
    assert list(cfg.tasks) == ["a"]


def test_load_config_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read"):
        load_config(tmp_path / "nope.toml")
