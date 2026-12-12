"""Command-line interface: ``dagcache run | graph | explain | affected | gc | stats | clean |
serve``.

Exit codes: 0 success, 1 a task failed (or would re-run, for ``explain --check``),
2 a usage or configuration error.

The remote cache URL comes from ``--remote-cache`` or ``$DAGCACHE_REMOTE``; its token
only from ``$DAGCACHE_REMOTE_TOKEN`` so it never shows up in process listings.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from collections.abc import Sequence
from contextlib import ExitStack, suppress
from pathlib import Path
from typing import IO

from dagcache import __version__
from dagcache.affected import GitError, affected_since
from dagcache.cache import LocalCache
from dagcache.config import Config, ConfigError, load_config
from dagcache.explain import History, explain
from dagcache.gc import collect
from dagcache.graph import CycleError, Graph
from dagcache.hashing import CACHE_DIR_NAME, expand_globs
from dagcache.remote import RemoteCache
from dagcache.remote_server import RemoteCacheServer
from dagcache.render import to_dot, to_mermaid
from dagcache.report import EventLog, format_summary, summary_event
from dagcache.scheduler import Executor, Options, Status, TaskReport
from dagcache.timing import analyse, chrome_trace, format_timing
from dagcache.units import format_size, parse_duration, parse_size
from dagcache.watch import Signature, Watcher, watched_files

CONFIG_NAME = "dagcache.toml"
REMOTE_ENV = "DAGCACHE_REMOTE"
TOKEN_ENV = "DAGCACHE_REMOTE_TOKEN"


class UsageError(Exception):
    pass


def find_config(start: Path) -> Path:
    """The nearest ``dagcache.toml`` in ``start`` or one of its parents."""
    for d in [start, *start.parents]:
        if (d / CONFIG_NAME).is_file():
            return d / CONFIG_NAME
    raise UsageError(f"no {CONFIG_NAME} found in {start} or any parent directory")


def _load(args: argparse.Namespace) -> Config:
    cfg = load_config(_config_path(args))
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


def _remote(args: argparse.Namespace) -> RemoteCache | None:
    url = args.remote_cache or os.environ.get(REMOTE_ENV)
    if not url:
        return None
    try:
        return RemoteCache(url, token=os.environ.get(TOKEN_ENV) or None,
                           timeout=args.remote_timeout)
    except ValueError as e:
        raise UsageError(str(e)) from e


def _config_path(args: argparse.Namespace) -> Path:
    return Path(args.config) if args.config else find_config(Path.cwd())


def cmd_run(args: argparse.Namespace) -> int:
    cfg = _load(args)
    if args.watch:
        return _watch(args, cfg)
    return _build(args, cfg)


def _watch(args: argparse.Namespace, cfg: Config) -> int:
    if args.since:
        raise UsageError("--watch cannot be combined with --since")
    config_path = _config_path(args)
    code = 0

    def snapshot() -> Signature:
        tasks = Graph.from_config(cfg).closure(args.targets) if args.targets else None
        return watched_files(cfg, config_path, tasks)

    def build(changed: list[str]) -> None:
        nonlocal cfg, code
        if changed:
            shown = ", ".join(changed[:5]) + (", ..." if len(changed) > 5 else "")
            sys.stderr.write(f"dagcache: change detected: {shown}\n")
            try:
                cfg = _load(args)
            except (UsageError, ConfigError, CycleError) as e:
                sys.stderr.write(f"dagcache: error: {e} (keeping the previous config)\n")
        code = _build(args, cfg)
        sys.stderr.write("dagcache: watching for changes (Ctrl-C to stop)\n")

    with suppress(KeyboardInterrupt):
        Watcher(snapshot, build, interval_s=args.interval).run(max_builds=args.max_builds)
    return code


def _build(args: argparse.Namespace, cfg: Config) -> int:
    targets: list[str] | None = args.targets or None
    if args.since:
        hit = affected_since(cfg, args.since).tasks
        targets = [t for t in hit if targets is None or t in targets]
        if not targets:
            sys.stdout.write(f"nothing affected since {args.since}\n")
            return 0
    cache = LocalCache.for_project(
        cfg.root, remote=_remote(args), remote_write=not args.remote_read_only
    )
    try:
        options = Options(
            jobs=args.jobs if args.jobs is not None else Options().jobs,
            use_cache=not args.no_cache,
            keep_going=args.keep_going, hermetic=args.hermetic or args.strict or args.verify,
            strict=args.strict, verify=args.verify, early_cutoff=args.early_cutoff,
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
        report = executor.run(targets)
        if log is not None:
            log.write(summary_event(report, cache.stats))
    for name in report.names(Status.FAILED):
        _print_failure(report.tasks[name], sys.stderr)
    if cache.stats.remote_errors:
        state = "disabled after" if cache.remote_disabled_reason else "had"
        sys.stderr.write(
            f"dagcache: warning: remote cache {state} {cache.stats.remote_errors} error(s); "
            f"last: {cache.last_remote_error}\n"
        )
    if args.events != "-":
        sys.stdout.write(format_summary(report, cache.stats))
        if args.timings:
            sys.stdout.write(format_timing(analyse(executor.graph, report)))
    if args.profile:
        with open(args.profile, "w", encoding="utf-8") as f:
            json.dump(chrome_trace(report, executor.graph), f)
    return 0 if report.ok else 1


def cmd_graph(args: argparse.Namespace) -> int:
    cfg = _load(args)
    render = to_dot if args.format == "dot" else to_mermaid
    sys.stdout.write(render(Graph.from_config(cfg), args.targets or None))
    return 0


def cmd_explain(args: argparse.Namespace) -> int:
    cfg = _load(args)
    result = explain(cfg, LocalCache.for_project(cfg.root), _history(cfg), args.targets or None,
                     early_cutoff=args.early_cutoff)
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


def cmd_affected(args: argparse.Namespace) -> int:
    cfg = _load(args)
    result = affected_since(cfg, args.since)
    names = [t for t in result.tasks if not args.targets or t in args.targets]
    if args.json:
        doc = {"since": args.since, "tasks": names, "config_changed": result.config_changed,
               "direct": {k: v for k, v in result.direct.items() if k in names}}
        sys.stdout.write(json.dumps(doc, indent=2, sort_keys=True) + "\n")
        return 0
    for name in names:
        if args.why:
            if result.config_changed:
                why = f"{CONFIG_NAME} changed"
            elif name in result.direct:
                why = "changed: " + ", ".join(result.direct[name])
            else:
                why = "depends on an affected task"
            sys.stdout.write(f"{name}\t{why}\n")
        else:
            sys.stdout.write(name + "\n")
    return 0


def _cache_dir(args: argparse.Namespace) -> Path:
    """``--dir`` (e.g. a ``serve`` root) or the current project's ``.dagcache``."""
    if args.dir:
        return Path(args.dir)
    return _config_path(args).resolve().parent / CACHE_DIR_NAME


def cmd_gc(args: argparse.Namespace) -> int:
    try:
        max_bytes = parse_size(args.max_size) if args.max_size else None
        max_age = parse_duration(args.max_age) if args.max_age else None
        grace = parse_duration(args.grace)
    except ValueError as e:
        raise UsageError(str(e)) from e
    if max_bytes is None and max_age is None and not args.orphans_only:
        raise UsageError("give --max-size and/or --max-age (or --orphans-only)")
    r = collect(_cache_dir(args), max_bytes=max_bytes, max_age_s=max_age, grace_s=grace,
                dry_run=args.dry_run)
    verb = "would remove" if args.dry_run else "removed"
    sys.stdout.write(
        f"{verb} {len(r.entries_removed)} of {r.entries_before} action(s), "
        f"{r.blobs_removed} blob(s) ({format_size(r.bytes_freed)}) and "
        f"{r.temp_files_removed} temp file(s); {format_size(r.bytes_kept)} kept\n"
    )
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    directory = _cache_dir(args)
    cache = LocalCache(directory)
    store = cache.cas.stats()
    entries = cache.ac.fingerprints()
    used = [t for t in (cache.ac.last_used(f) for f in entries) if t is not None]
    doc = {"directory": str(directory), "actions": len(entries), "blobs": store.blobs,
           "bytes": store.bytes, "oldest_use": min(used, default=None),
           "newest_use": max(used, default=None)}
    if args.json:
        sys.stdout.write(json.dumps(doc, indent=2) + "\n")
    else:
        sys.stdout.write(f"{directory}: {len(entries)} action(s), {store.blobs} blob(s), "
                         f"{format_size(store.bytes)}\n")
    return 0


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


def cmd_serve(args: argparse.Namespace) -> int:
    token = os.environ.get(TOKEN_ENV) or None
    if token is None and args.host not in ("127.0.0.1", "localhost", "::1"):
        raise UsageError(f"refusing to serve on {args.host} without ${TOKEN_ENV} set")
    server = RemoteCacheServer(Path(args.root), args.host, args.port, token=token,
                               max_body=args.max_body_mb << 20, verbose=args.verbose)
    sys.stderr.write(f"dagcache: serving {args.root} at {server.url}\n")
    sys.stderr.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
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
    run.add_argument("--early-cutoff", action="store_true",
                     help="don't re-run dependents of a task whose outputs did not change")
    run.add_argument("--events", metavar="FILE",
                     help="write a JSON-lines event log to FILE ('-' for stdout)")
    run.add_argument("-q", "--quiet", action="store_true", help="no per-task progress lines")
    run.add_argument("--timings", action="store_true",
                     help="print the critical path and achieved parallelism")
    run.add_argument("--profile", metavar="FILE",
                     help="write a Chrome/Perfetto trace of the build to FILE")
    run.add_argument("-w", "--watch", action="store_true",
                     help="rebuild whenever an input or the config changes")
    run.add_argument("--interval", type=float, default=0.5, metavar="SECONDS",
                     help="watch polling interval (default: 0.5)")
    run.add_argument("--max-builds", type=int, help=argparse.SUPPRESS)  # for tests
    run.add_argument("--since", metavar="REV",
                     help="only build tasks affected by git changes since REV")
    run.add_argument("--remote-cache", metavar="URL",
                     help=f"remote cache server (default: ${REMOTE_ENV})")
    run.add_argument("--remote-read-only", action="store_true",
                     help="fetch from the remote cache but never upload")
    run.add_argument("--remote-timeout", type=float, default=10.0, metavar="SECONDS",
                     help="per-request remote timeout (default: 10)")
    run.set_defaults(func=cmd_run)

    graph = sub.add_parser("graph", help="print the task graph")
    graph.add_argument("targets", nargs="*")
    graph.add_argument("--format", choices=["dot", "mermaid"], default="dot")
    graph.set_defaults(func=cmd_graph)

    exp = sub.add_parser("explain", help="say which tasks would re-run and why")
    exp.add_argument("targets", nargs="*")
    exp.add_argument("--check", action="store_true", help="exit 1 if anything would re-run")
    exp.add_argument("--early-cutoff", action="store_true",
                     help="predict as run --early-cutoff would build")
    exp.set_defaults(func=cmd_explain)

    aff = sub.add_parser("affected", help="list tasks affected by git changes since REV")
    aff.add_argument("targets", nargs="*", help="only report these tasks")
    aff.add_argument("--since", required=True, metavar="REV", help="git revision to diff")
    aff.add_argument("--why", action="store_true", help="show why each task is affected")
    aff.add_argument("--json", action="store_true", help="machine-readable output")
    aff.set_defaults(func=cmd_affected)

    gc = sub.add_parser("gc", help="shrink the cache: drop old and least-recently-used actions")
    gc.add_argument("--max-size", metavar="SIZE", help="size budget, e.g. 500M or 2G")
    gc.add_argument("--max-age", metavar="AGE", help="drop actions unused for AGE, e.g. 7d")
    gc.add_argument("--orphans-only", action="store_true",
                    help="only delete blobs no action references")
    gc.add_argument("--grace", default="1h", metavar="AGE",
                    help="never delete unreferenced blobs younger than this (default: 1h)")
    gc.add_argument("-n", "--dry-run", action="store_true", help="report, delete nothing")
    gc.add_argument("--dir", help="cache directory (default: this project's .dagcache)")
    gc.set_defaults(func=cmd_gc)

    stats = sub.add_parser("stats", help="show cache size")
    stats.add_argument("--dir", help="cache directory (default: this project's .dagcache)")
    stats.add_argument("--json", action="store_true")
    stats.set_defaults(func=cmd_stats)

    clean = sub.add_parser("clean", help="delete the local cache")
    clean.add_argument("targets", nargs="*", help="with --outputs: only these tasks' outputs")
    clean.add_argument("--outputs", action="store_true",
                       help="also delete declared output files from the working tree")
    clean.set_defaults(func=cmd_clean)

    serve = sub.add_parser("serve", help="run a remote cache server")
    serve.add_argument("root", help="directory to store the shared cache in")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8765)
    serve.add_argument("--max-body-mb", type=int, default=512,
                       help="largest accepted upload in MiB (default: 512)")
    serve.add_argument("-v", "--verbose", action="store_true", help="log every request")
    serve.set_defaults(func=cmd_serve)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        code: int = args.func(args)
    except (UsageError, ConfigError, CycleError, GitError) as e:
        sys.stderr.write(f"dagcache: error: {e}\n")
        return 2
    return code
