---
name: necroflow-style
description: necroflow coding style for AI agents — invariants and anti-patterns derived from the git history. Load before writing or refactoring necroflow source code.
---

# necroflow coding style for AI agents

Derived from the git history: what the refactors converged on, and why.

## Core principles

### Filesystem is state — no databases
Prefer plain files over embedded databases for local state.
- The commit record is `.rip/dependencies.toml`: deleted when an attempt starts, written last on success
- Concurrency lock is `fcntl.flock` on `.rip/necroflow.lock`
- Provenance is `dependencies.toml` + `{filename}.hash` — readable without tooling
- Rationale: SQLite was dropped because plain files compose better with standard Unix tools, survive crashes identically, and eliminate a dependency.

### Content-addressed, not time-addressed
A stat signature guards a stored-hash fast path; timestamps are not freshness policy.
- Consumers persist a tagged `consumed_hash` for each parent Node.
- Compare consumed hash with current parent bytes after parent RuleCall settles.
- A rebuilt parent reruns its consumers only when its bytes change; identical rebuilt bytes keep them cached.
- Constraints and `repeat` remain outside fingerprints.
- Use framed canonical SHA-256 identity, not `repr(tuple(...))`.

### Identity via stable keys, never `id()`
`id(obj)` is object identity — it breaks across DAG deduplication.
Use `node.relative_path` for Node identity and `call.relative_path` for RuleCall identity. Serialize with `.as_posix()`. Object identity breaks across canonical interning and process boundaries.

### Single responsibility per module
When a module grows a second conceptual domain, extract it:
- `nodes.py` — Node and Node typed output concepts
- `rule_call.py` — RuleCall identity, command realization, persisted state and metadata
- `planning.py` — required closure, `Verdict`, and lazy cache classification
- `rules.py` — declarations, contracts, mutability, resource parsing
- `schedulers.py` — RuleCall Scheduler protocol and FIFO
- `executor.py` — orchestration: `Execution` phases, `ResourcePool`, cleanup, failures
- `runners.py` — running one call: default runner, retries, timing, `Outcome`
- `report.py` — `RuleCallExecution` events and `run.toml` records

### Methods own their domain
State transitions belong on the object that owns the state.
- `call.discard_commit()`, `call.is_committed`, `call.read_dependencies()` → on `RuleCall`
- Per-run state (`Phase`) belongs to the executor's `Execution`; cache verdicts to `ExecutionPlan`
- `rule.resources` → on `Command`
- Free functions in `executor.py` that operated on node internals were moved to methods

### Ordered registries before derived schedulers
`DAG.calls` insertion order already supplies deterministic FIFO. Keep scheduling policy minimal until measured needs justify derived topology or persistent scheduler state.

### Context managers for paired operations
`_acquire_lock()` is a `@contextmanager`, not a manual try/finally.
Prefer `with` over manual resource management for anything that pairs acquire/release.

### Security: quote paths going to shell
`RuleCall.resolve()` wraps Path substitutions with `shlex.quote()` before formatting string commands.
Config values (`str`/`int`) are NOT quoted — they're user-controlled content.
List commands bypass the shell entirely and need no quoting.

## Test style

### Every edge case gets a docstring
Test docstrings explain the INVARIANT, not the steps:
```python
def test_execute_handles_outdir_with_spaces(tmp_path):
    """String command placeholders must survive output paths containing spaces.

    Necroflow owns the generated output paths, so callers should not have to
    manually quote every {output} and {input} placeholder just because the
    selected outdir contains whitespace.
    """
```

### Regression tests land in the same commit as the fix
The pattern throughout: `fix: <description>` commits include both the fix and the test in one diff.

### Read the failing test docstring first
The docstring IS the spec. Before investigating a failure, read what the test says it is guarding.

## Origin-era anti-patterns (June 10–20)

These were the vibe-coded starting points that all got replaced. Don't recreate them.

### Magic auto-registration via `ContextVar`
The first pipeline API was `with Pipeline() as P:` — rules auto-registered nodes into the active `ContextVar`. Clever but untestable and surprising.
Replaced with explicit attribute assignment `P.bam = align(...)`. Explicit beats implicit.
The current `@workflow` ContextVar supplies rule ownership only; labels still
require `P.name = node` or `P[label] = node`. It does not auto-register labels.

### External deps for things pure Python can do
`pipeline.plot()` used `networkx` + `matplotlib` for DAG rendering. Removed. Replaced with a small pure-Python Graphviz DOT writer. No dependency beats a dependency.

### Set-based done-tracking via `id()`
The first executor: `done_ids = {id(n) for n in nodes if check_cache(n)}`. Two problems:
1. `id()` breaks after deduplication (aliased nodes)
2. A set of done ids carries no failure/running state — a `Phase` per call key makes run state queryable.

### SQLite as "proper" persistence
`StateDB` (SQLite) was introduced June 20, removed June 25 — 5 days. A plain `.rip/state` file (since folded into `dependencies.toml` as the commit record) was simpler, survived crashes identically, required no dependency, and composed with standard tools. Don't reach for a database for simple flags.

### No tests until it hurts
First 9 days had zero tests. First tests (June 19) immediately exposed a co-output collision bug (`_node_hash` colliding for sibling outputs) that had been invisible. Write tests from the first non-trivial function.

### Dead-on-arrival functions
`check_cache()` existed from the initial executor and was never correctly integrated — it was deleted without ever being properly called. `@input_rule` was a separate decorator (vs `@rule`) that lasted ~2 days. Don't write code you're not sure you need.

## What to avoid (summary)

- `repr(tuple(...))` for hashing — use `hashlib.sha256` updated incrementally
- `id(n)` as dict keys or set members — use stable `.relative_path`
- `ContextVar` magic for implicit registration — use explicit assignment
- External deps (networkx, matplotlib) when pure Python works
- SQLite for simple local state flags
- Free functions that mutate object internals — make them methods
- Monolithic modules — extract when a second domain appears
- Dead code — delete it immediately (`check_cache`, `StateDB`, `@input_rule`)
- `object.__setattr__`/`__getattribute__` overrides when plain attribute access works
- Tests that arrive after the first bug — write them with the feature
