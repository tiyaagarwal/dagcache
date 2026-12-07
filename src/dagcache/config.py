"""Parsing and validation of ``dagcache.toml``."""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
_ALLOWED_KEYS = {"cmd", "inputs", "outputs", "deps", "env", "timeout", "description"}


class ConfigError(ValueError):
    """Raised when the configuration file is malformed."""


@dataclass(frozen=True)
class Task:
    name: str
    cmd: str
    inputs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    deps: tuple[str, ...] = ()
    env: tuple[tuple[str, str], ...] = ()
    timeout: float | None = None
    description: str = ""


@dataclass(frozen=True)
class Config:
    root: Path
    tasks: dict[str, Task] = field(default_factory=dict)


def _str_list(task: str, key: str, value: Any) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ConfigError(f"task {task!r}: {key!r} must be a list of strings")
    if len(set(value)) != len(value):
        raise ConfigError(f"task {task!r}: {key!r} contains duplicates")
    return tuple(value)


def _check_relative(task: str, key: str, patterns: tuple[str, ...]) -> None:
    for p in patterns:
        parts = Path(p).parts
        if Path(p).is_absolute() or ".." in parts:
            raise ConfigError(
                f"task {task!r}: {key!r} pattern {p!r} must be relative and stay inside the root"
            )


def _parse_task(name: str, raw: Any) -> Task:
    if not _NAME_RE.match(name):
        raise ConfigError(f"invalid task name {name!r}")
    if not isinstance(raw, dict):
        raise ConfigError(f"task {name!r} must be a table")
    unknown = set(raw) - _ALLOWED_KEYS
    if unknown:
        raise ConfigError(f"task {name!r}: unknown keys {sorted(unknown)}")
    cmd = raw.get("cmd")
    if not isinstance(cmd, str) or not cmd.strip():
        raise ConfigError(f"task {name!r}: 'cmd' must be a non-empty string")
    inputs = _str_list(name, "inputs", raw.get("inputs", []))
    outputs = _str_list(name, "outputs", raw.get("outputs", []))
    deps = _str_list(name, "deps", raw.get("deps", []))
    _check_relative(name, "inputs", inputs)
    _check_relative(name, "outputs", outputs)
    if name in deps:
        raise ConfigError(f"task {name!r} depends on itself")
    env_raw = raw.get("env", {})
    if not isinstance(env_raw, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in env_raw.items()
    ):
        raise ConfigError(f"task {name!r}: 'env' must be a table of strings")
    timeout = raw.get("timeout")
    if timeout is not None and (
        isinstance(timeout, bool) or not isinstance(timeout, int | float) or timeout <= 0
    ):
        raise ConfigError(f"task {name!r}: 'timeout' must be a positive number")
    description = raw.get("description", "")
    if not isinstance(description, str):
        raise ConfigError(f"task {name!r}: 'description' must be a string")
    return Task(
        name=name,
        cmd=cmd,
        inputs=inputs,
        outputs=outputs,
        deps=deps,
        env=tuple(sorted(env_raw.items())),
        timeout=float(timeout) if timeout is not None else None,
        description=description,
    )


def parse_config(text: str, root: Path) -> Config:
    """Parse TOML ``text``; unknown dependencies are rejected."""
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"invalid TOML: {e}") from e
    raw_tasks = data.get("task", {})
    if not isinstance(raw_tasks, dict) or not raw_tasks:
        raise ConfigError("config must define at least one [task.<name>] table")
    tasks = {name: _parse_task(name, raw) for name, raw in raw_tasks.items()}
    for t in tasks.values():
        for d in t.deps:
            if d not in tasks:
                raise ConfigError(f"task {t.name!r} depends on unknown task {d!r}")
    return Config(root=root, tasks=tasks)


def load_config(path: Path) -> Config:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as e:
        raise ConfigError(f"cannot read {path}: {e}") from e
    return parse_config(text, path.resolve().parent)
