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
- [ ] Config parser + validation
- [ ] DAG model, toposort, cycle detection
- [ ] Input hashing and Merkle fingerprints
- [ ] Unit tests for all of the above

### Tue - storage
- [ ] CAS (atomic writes, dedup, verify, size accounting)
- [ ] Action cache + output manifests
- [ ] Output capture/restore incl. file modes
- [ ] Corruption handling (bad blob -> treat as miss)

### Wed - execution
- [ ] Task runner (subprocess, env, timeouts, stdout/stderr capture)
- [ ] Parallel scheduler with failure propagation
- [ ] Cache hit/miss integration tests
- [ ] Hypothesis tests: scheduler respects deps for random DAGs

### Thu - hermeticity
- [ ] Sandbox dir with declared inputs only
- [ ] Undeclared-output detection
- [ ] Non-determinism check (`--verify`: run twice, compare output digests)

### Fri - CLI
- [ ] `run`, `graph` (dot/mermaid), `explain` (why a task is stale), `clean`
- [ ] Structured event log / summary table
- [ ] CLI integration tests

### Sat - big feature day
- [ ] Remote cache server + client, fallback and write-through
- [ ] `affected --since <git ref>`
- [ ] Cache GC (LRU by size/age)
- [ ] Watch mode (polling)
- [ ] Critical-path analysis and timing report
- [ ] Many tests for each

### Sun - evidence and polish
- [ ] Benchmarks: cold vs warm, scaling over DAG shape, remote cache
- [ ] Examples (C-free: file transforms, a multi-stage site build)
- [ ] README with measured results, design notes, limitations
- [ ] Demo script

## Stretch
- Task groups/patterns, `--jobs` auto-tuning, output compression, cache stats command,
  signal handling/cancellation, glob `**` semantics tests, symlink policy.
