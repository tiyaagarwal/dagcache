# dagcache plan

Goal: a hermetic, content-addressed incremental task runner (a small Bazel/Dagger-style
core) with a Merkle-fingerprinted task DAG, parallel scheduler, sandboxed execution and
local + remote caches. Pure standard library at runtime; Python >= 3.11.

## Design

- **Config** (`dagcache.toml`): tasks with `cmd`, `inputs` (globs), `outputs` (globs),
  `deps`, `env`.
- **Fingerprint**: `sha256(cmd, env, sorted input digests, dep fingerprints)`. Because dep
  fingerprints feed in, the DAG is a Merkle tree: changing one leaf invalidates exactly its
  transitive dependents.
- **Content-addressed store (CAS)**: blobs by sha256, atomically written, dedup'd.
- **Action cache**: fingerprint -> manifest (output paths, blob digests, modes, stdout,
  exit code). A hit restores outputs from the CAS without running the command.
- **Scheduler**: topological, parallel (bounded workers), failure propagation (dependents
  are `skipped`), cycle detection with a readable path.
- **Hermetic mode**: run each task in a scratch dir containing only declared inputs and dep
  outputs; undeclared reads fail, undeclared outputs are reported.
- **Remote cache**: HTTP server/client speaking a tiny CAS protocol.

## Milestones

### Mon - foundations
- [x] Scaffold, CI, lint, strict typing
- [x] Config parser + validation
- [x] DAG model, toposort, cycle detection
- [x] Input hashing and Merkle fingerprints
- [x] Unit tests for all of the above

### Tue - storage
- [x] CAS (atomic writes, dedup, verify, size accounting)
- [x] Action cache + output manifests
- [x] Output capture/restore incl. file modes
- [x] Corruption handling (bad blob -> treat as miss)

### Wed - execution (done Thu; Wed session was missed)
- [x] Task runner (subprocess, env, timeouts, stdout/stderr capture)
- [x] Parallel scheduler with failure propagation
- [x] Cache hit/miss integration tests
- [x] Hypothesis tests: scheduler respects deps for random DAGs

### Thu - hermeticity
- [x] Sandbox dir with declared inputs only
- [x] Undeclared-output detection
- [x] Non-determinism check (`--verify`: run twice, compare output digests)

### Fri - CLI
- [x] `run`, `graph` (dot/mermaid), `explain` (why a task is stale), `clean`
- [x] Structured event log / summary table
- [x] CLI integration tests
- [x] Sandboxes pre-create declared output directories (found while testing `--verify`)

### Sat - big feature day
- [x] Remote cache server + client, fallback and write-through (verified transfers,
      409 on dangling manifests, bearer token, circuit breaker, `serve` command)
- [x] `affected --since <git ref>` (pure glob matcher property-tested against disk)
- [x] Cache GC (age + refcounted LRU size budget, grace period, `gc`/`stats` commands)
- [x] Watch mode (polling, debounce, outputs excluded to avoid self-triggering)
- [x] Critical-path analysis and timing report (`--timings`, Chrome trace `--profile`)
- [x] Many tests for each
- [x] Pulled forward from Stretch: early cutoff (`--early-cutoff`)

### Sun - evidence and polish
- [ ] Benchmarks: cold vs warm, scaling over DAG shape, remote cache
- [ ] Examples (C-free: file transforms, a multi-stage site build)
- [ ] README with measured results, design notes, limitations
- [ ] Demo script

## Stretch
- ~~Early cutoff~~ (done Sat).
- Remote cache: streaming uploads/downloads instead of whole blobs in memory; server-side
  GC on a schedule.
- Hardlink/reflink staging for large sandbox inputs instead of copies.
- Task groups/patterns, `--jobs` auto-tuning, output compression, cache stats command,
  signal handling/cancellation, glob `**` semantics tests, symlink policy.
