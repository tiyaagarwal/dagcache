# dagcache

Hermetic, content-addressed incremental task runner. Work in progress; see PLAN.md.

## Usage

Describe tasks in a `dagcache.toml` at the project root:

```toml
[task.gen]
cmd = "tr a-z A-Z < src/words.txt > build/upper.txt"
inputs = ["src/words.txt"]
outputs = ["build/upper.txt"]

[task.count]
cmd = "wc -l < build/upper.txt > build/count.txt"
inputs = ["build/upper.txt"]
outputs = ["build/count.txt"]
deps = ["gen"]
```

Then, from anywhere inside the project:

```bash
dagcache run                      # build everything; unchanged tasks are restored from cache
dagcache run count -j 4           # build one target and its dependencies
dagcache run --hermetic --strict  # sandbox each task; fail on undeclared outputs or input edits
dagcache run --verify             # run each task twice in sandboxes; fail if outputs differ
dagcache run --events -           # JSON-lines event log on stdout
dagcache explain                  # which tasks would re-run, and why (no commands are run)
dagcache explain --check          # exit 1 if anything is stale (useful in CI)
dagcache graph --format mermaid   # or dot (the default)
dagcache clean --outputs          # delete .dagcache and declared output files
dagcache run --early-cutoff       # skip dependents when a re-run produced identical outputs
dagcache run --watch              # rebuild whenever an input or dagcache.toml changes
dagcache run --timings            # print the critical path and achieved parallelism
dagcache run --profile trace.json # Chrome/Perfetto trace of the build
dagcache affected --since main    # tasks touched by git changes since main (--why, --json)
dagcache run --since main         # build only those tasks
dagcache gc --max-size 2G --max-age 14d   # LRU + age eviction (-n for a dry run)
dagcache stats                    # cache size
```

Exit codes: `0` success, `1` a task failed (or, with `explain --check`, something is
stale), `2` a usage or configuration error such as an unknown task or a dependency cycle.

## Shared remote cache

Any directory can be served as a shared cache over HTTP; builds on other machines (or CI
jobs) then fetch each other's results instead of re-running tasks:

```bash
DAGCACHE_REMOTE_TOKEN=... dagcache serve /srv/dagcache --host 0.0.0.0 --port 8765
DAGCACHE_REMOTE_TOKEN=... dagcache run --remote-cache http://cache-host:8765
dagcache run --remote-cache http://cache-host:8765 --remote-read-only   # e.g. for PRs
dagcache gc --dir /srv/dagcache --max-size 50G                         # on the server
```

- **Two tiers.** A local miss asks the remote; the manifest and only the blobs missing
  locally are downloaded, then restored as usual. Fresh results are written through.
- **Nothing is trusted.** The client re-hashes every downloaded blob and validates every
  manifest; the server re-hashes every upload and refuses manifests that reference blobs
  it does not hold (HTTP 409), so a half-finished upload never becomes a dangling entry.
- **Never fails a build.** Remote errors become cache misses. After three consecutive
  errors a circuit breaker switches the remote off for the rest of the run, so a dead
  server costs a few timeouts, not one per task. The run ends with a warning.
- **Auth.** An optional shared bearer token, read only from `$DAGCACHE_REMOTE_TOKEN` so it
  never appears in `ps` output. `serve` refuses to bind a non-loopback address without
  one. Use a TLS-terminating proxy for traffic that leaves a trusted network.

## Garbage collection

`dagcache gc` first drops actions unused for longer than `--max-age`, then evicts the
least recently used actions until the blobs still reachable fit `--max-size`. Blobs are
shared between actions, so eviction is refcounted: dropping an action frees only the
blobs no surviving action references. Unreferenced blobs younger than `--grace`
(default 1h) are kept, because a concurrent build stores blobs before the manifest that
points at them. Manifests are deleted before blobs, so no entry ever dangles. Every hit
refreshes the action's last-use time.

## Affected tasks

`dagcache affected --since REV` lists the tasks whose declared inputs cover a path that
changed since `REV` (committed, staged, unstaged, deleted, both sides of a rename, and
untracked non-ignored files), plus everything downstream of them. A change to
`dagcache.toml` conservatively affects every task. Matching works on paths alone (so
deleted files count) with the same glob semantics as on-disk expansion; a Hypothesis
test checks the two agree on random trees.

## Watch mode and timing

`run --watch` polls the inputs of the selected tasks plus `dagcache.toml` by
`(mtime, size)` and rebuilds after the tree has been quiet for a short debounce. Declared
outputs are never watched, even when another task consumes them, so a build cannot
trigger itself. `run --timings` reports the critical path (the longest dependency chain by
duration, a lower bound on wall time at any parallelism), total work and achieved
parallelism; `--profile` writes the same build as a trace for `chrome://tracing` or
Perfetto, with one lane per concurrently busy worker.

## Early cutoff

By default a task's fingerprint includes its dependencies' fingerprints, so any change
upstream re-runs everything downstream. With `--early-cutoff` a dependent records its
dependencies' *output digests* instead: if `norm` re-runs after a reordered input but
writes byte-identical `norm.txt`, every task after it stays cached (see
`tests/test_early_cutoff.py`, which also checks that the cutoff can stop mid-chain and
that real changes still propagate). It is opt-in because it is only sound when tasks
affect each other solely through declared outputs, which `--strict` enforces. Pass the
same flag to `explain` so its predictions match.
