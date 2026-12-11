"""Command-line interface: ``dagcache run | graph | explain | clean``.

Exit codes: 0 success, 1 a task failed (or would re-run, for ``explain --check``),
2 a usage or configuration error.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from collections.abc import Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import IO

from dagcache import __version__
from dagcache.cache import LocalCache
from dagcache.config import Config, ConfigError, load_config
from dagcache.explain import History, explain
from dagcache.graph import CycleError, Graph
from dagcache.hashing import CACHE_DIR_NAME, expand_globs
from dagcache.render import to_dot, to_mermaid
from dagcache.report import EventLog, format_summary, summary_event
from dagcache.scheduler import Executor, Options, Status, TaskReport

CONFIG_NAME = "dagcache.toml"


class UsageError(Exception):
    pass


def find_config(start: Path) -> Path:
    """The nearest ``dagcache.toml`` in ``start`` or one of its parents."""
    for d in [start, *start.parents]:
        if (d / CONFIG_NAME).is_file():
            return d / CONFIG_NAME
    raise UsageError(f"no {CONFIG_NAME} found in {start} or any parent directory")


def _load(args: argparse.Namespace) -> Config:
    path = Path(args.config) if args.config else find_config(Path.cwd())
    cfg = load_config(path)
    Graph.from_config(cfg)  # surface cycles before doing any work
    unknown = sorted(set(args.targets) - set(cfg.tasks))
    if unknown:
        raise UsageError(f"unknown task(s): {', '.join(unknown)}")
    return cfg


def _history(cfg: Config) -> History:
    return History(cfg.root / CACHE_DIR_NAME / "history")


def _print_failure(r: TaskReport, out: IO[str]) -> None:
    out.write(f"--- {r.name} failed: {r.reason}\n")
    for label, data in (("stdout", r.stdout), ("stderr", r.stderr)):
        text = data.decode("utf-8", errors="replace").rstrip()
        if text:
            out.write(f"[{label}]\n{text}\n")


def cmd_run(args: argparse.Namespace) -> int:
    cfg = _load(args)
    cache = LocalCache.for_project(cfg.root)
    try:
        options = Options(
            jobs=args.jobs if args.jobs is not None else Options().jobs,
            use_cache=not args.no_cache,
            keep_going=args.keep_going, hermetic=args.hermetic or args.strict or args.verify,
            strict=args.strict, verify=args.verify,
        )
    except ValueError as e:
        raise UsageError(str(e)) from e
    with ExitStack() as stack:
        log: EventLog | None = None
        if args.events == "-":
            log = EventLog(sys.stdout)
        elif args.events:
            log = EventLog(stack.enter_context(open(args.events, "w", encoding="utf-8")))

        def on_event(r: TaskReport) -> None:
            if log is not None:
                log.task(r)
            if not args.quiet and args.events != "-":
                sys.stderr.write(f"[{r.status}] {r.name}\n")

        executor = Executor(cfg, cache, options, on_event=on_event, history=_history(cfg))
        report = executor.run(args.targets or None)
        if log is not None:
            log.write(summary_event(report, cache.stats))
    for name in report.names(Status.FAILED):
        _print_failure(report.tasks[name], sys.stderr)
    if args.events != "-":
        sys.stdout.write(format_summary(report, cache.stats))
    return 0 if report.ok else 1


def cmd_graph(args: argparse.Namespace) -> int:
    cfg = _load(args)
    render = to_dot if args.format == "dot" else to_mermaid
    sys.stdout.write(render(Graph.from_config(cfg), args.targets or None))
    return 0


def cmd_explain(args: argparse.Namespace) -> int:
    cfg = _load(args)
    result = explain(cfg, LocalCache.for_project(cfg.root), _history(cfg), args.targets or None)
    stale = 0
    for name in Graph.from_config(cfg).order:
        if name not in result:
            continue
        e = result[name]
        if not e.reasons:
            sys.stdout.write(f"{name}: up to date\n")
            continue
        stale += 1
        sys.stdout.write(f"{name}: will run\n")
        for reason in e.reasons:
            sys.stdout.write(f"  - {reason}\n")
    return 1 if args.check and stale else 0


def cmd_clean(args: argparse.Namespace) -> int:
    cfg = _load(args)
    cache_dir = cfg.root / CACHE_DIR_NAME
    freed = sum(p.stat().st_size for p in cache_dir.rglob("*") if p.is_file())
    shutil.rmtree(cache_dir, ignore_errors=True)
    removed = 0
    if args.outputs:
        names = args.targets or list(cfg.tasks)
        for name in names:
            for rel in expand_globs(cfg.root, cfg.tasks[name].outputs):
                (cfg.root / rel).unlink()
                removed += 1
    msg = f"removed {cache_dir} ({freed} bytes)"
    if args.outputs:
        msg += f" and {removed} output file(s)"
    sys.stdout.write(msg + "\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="dagcache", description=__doc__.splitlines()[0])
    p.add_argument("--version", action="version", version=f"dagcache {__version__}")
    p.add_argument("-c", "--config", help=f"path to {CONFIG_NAME} (default: search upwards)")
    sub = p.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="build targets (default: all tasks)")
    run.add_argument("targets", nargs="*")
    run.add_argument("-j", "--jobs", type=int, help="parallel workers (default: CPU count)")
    run.add_argument("--no-cache", action="store_true", help="ignore cached results")
    run.add_argument("-k", "--keep-going", action="store_true",
                     help="keep building independent tasks after a failure")
    run.add_argument("--hermetic", action="store_true", help="run tasks in sandboxes")
    run.add_argument("--strict", action="store_true",
                     help="fail tasks with hermeticity violations (implies --hermetic)")
    run.add_argument("--verify", action="store_true",
                     help="run each task twice and fail on differing outputs (implies --hermetic)")
    run.add_argument("--events", metavar="FILE",
                     help="write a JSON-lines event log to FILE ('-' for stdout)")
    run.add_argument("-q", "--quiet", action="store_true", help="no per-task progress lines")
    run.set_defaults(func=cmd_run)

    graph = sub.add_parser("graph", help="print the task graph")
    graph.add_argument("targets", nargs="*")
    graph.add_argument("--format", choices=["dot", "mermaid"], default="dot")
    graph.set_defaults(func=cmd_graph)

    exp = sub.add_parser("explain", help="say which tasks would re-run and why")
    exp.add_argument("targets", nargs="*")
    exp.add_argument("--check", action="store_true", help="exit 1 if anything would re-run")
    exp.set_defaults(func=cmd_explain)

    clean = sub.add_parser("clean", help="delete the local cache")
    clean.add_argument("targets", nargs="*", help="with --outputs: only these tasks' outputs")
    clean.add_argument("--outputs", action="store_true",
                       help="also delete declared output files from the working tree")
    clean.set_defaults(func=cmd_clean)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        code: int = args.func(args)
    except (UsageError, ConfigError, CycleError) as e:
        sys.stderr.write(f"dagcache: error: {e}\n")
        return 2
    return code
