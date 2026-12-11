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
```

Exit codes: `0` success, `1` a task failed (or, with `explain --check`, something is
stale), `2` a usage or configuration error such as an unknown task or a dependency cycle.
