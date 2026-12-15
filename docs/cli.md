# Command-Line Interface

[Previous: Caching](caching.md) | [README](../README.md) | [Next: Job TOML and Parameter Grids](job-toml.md)

## Project scaffolding

Create a starter workflow with:

```bash
necroflow init my-workflow
```

The command copies the canonical template into `my-workflow`. It refuses to write into a non-empty directory unless `--force` is passed.

## Command-line interface

necroflow ships a `necroflow` command. Each positional argument is a **job
TOML** — a self-contained file that specifies the workflow, optional
requested outputs, and user config params. For each expanded job, the CLI
constructs one shared `DAG(nodes_dir)`, creates each
`Pipeline(dag, shellpath=...)`, and calls
`build_workflow(P, config)`. Command calls intern immediately; after the workflow returns,
the CLI calls `P.finish()`, then resolves requested labels or sinks with
`dag.require(...)`. Qualified labels created by `P.subpipeline(prefix)` are
requested with their full paths, for example `samples/A/counts`.

Only the job TOML is required. `--nodes-dir` and `--results-dir` default to
`nodes` and `results` in the current directory, so this is a complete command:

```bash
necroflow job.toml
```

All options:

```bash
necroflow [--nodes-dir nodes] [--results-dir results] [-c N|all] \
          [--constraint KEY=VALUE ...] [--keep-going] [--autoclean] [--dry-run] [--preflight] \
          [--invalidate LABEL ...] [--reap NAME ...] [--reap-file PATH] \
          [--validation PATH.py:FUNCTION ...] [--scheduler NAME|PATH.py:FUNCTION] [--shellpath PATH] \
          [--hasher NAME|PATH.py:CLASS] [--reporter PATH.py:FUNCTION] \
          [--long-names] [--patch PATCH.toml ...] [--config KEY=VALUE ...] [--configtable TABLE.csv|TABLE.tsv] [--pipeline PATH.py:FUNCTION] [--request LABEL ...] \
          JOB.toml [JOB2.toml ...]
```

| Flag | Meaning |
|---|---|
| `--nodes-dir DIR` | Hashed node output store (default: `nodes`). |
| `--results-dir DIR` | Per-job copied outputs and manifests (default: `results`). |
| `-c N` / `-call` | Thread cap — integer or `all`, like in Snakemake (default here: all CPUs). |
| `--constraint KEY=VALUE` | Additional resource cap. Repeatable. Accepts SI/binary suffixes. |
| `--keep-going` / `-k` | Continue past failures; collect all errors at the end, like in Snakemake. |
| `--autoclean` | Delete orphan outputs and intermediate provenance folders, including `{workdir}` side files. |
| `--dry-run` / `-n` | Show what would run without executing, like in Snakemake. |
| `--preflight` | Check that the calls which would run have what they need from outside (external input files, programs, container runtimes and images), then exit without running anything. See [Preflight](#preflight). |
| `--invalidate LABEL` | Force an already-requested pipeline label to rerun. Repeatable. |
| `--reap NAME` | Force labels listed under `NAME` in `reap.toml` to rerun. Repeatable. |
| `--reap-file PATH` | TOML file for named invalidation sets (default: `reap.toml`). |
| `--validation PATH.py:FUNCTION` | Validate each expanded job config with a Python callable. Repeatable. |
| `--scheduler NAME|PATH.py:FUNCTION` | Run-only scheduler: `fifo` (default) or a local three-argument RuleCall callable. |
| `--hasher NAME|PATH.py:CLASS` | Output content hasher: `blake3` (default), `sha256`, or a local class with `name` and `hash_path(path, threads)`. Switching makes every consumer rerun once. |
| `--reporter PATH.py:FUNCTION` | Call a local Python function for each job's completed execution summary. Run only. |
| `--shellpath PATH` | Executable shell for string commands, e.g. `/bin/bash`. Defaults to Python's system shell behavior. |
| `--patch PATCH.toml` | TOML merged over every job given, before grid expansion; patch keys win and `x` replaces `x__grid` (or vice versa). Repeatable, applied in order. See [Patches and `--config`](job-toml.md#patches-and---config). |
| `--config KEY=VALUE` | Set one config value in every job given, as Snakemake's `--config` does. Dotted keys reach nested tables; `VALUE` is read as TOML, else kept as a string. Repeatable, applied after `--patch`. See [Patches and `--config`](job-toml.md#patches-and---config). |
| `--configtable TABLE.csv\|TABLE.tsv` | Run every job given once per table row. Columns are dotted job keys that must exist (metadata keys may be added); cells are read like `--config` values and must not be empty; an `id` column names rows, otherwise `row+1`, `row+2`, .... See [Config tables](job-toml.md#config-tables). |
| `--pipeline PATH.py:FUNCTION` | Workflow for every job given, taking precedence over each job's `.pipeline`; jobs may then omit `.pipeline`. |
| `--request LABEL` | Pipeline label to request in every job given, taking precedence over each job's `.requests`. Repeatable. |
| `--long-names` | Use full nested parameter paths in generated job/result labels (`job__ref+hg38`) instead of the default short, deduplicated form (`job__hg38`). See [Job TOML and Parameter Grids](job-toml.md). |

```bash
necroflow --invalidate counts job.toml
necroflow --reap quick --reap-file reap.toml job.toml
```

The command line takes precedence over the job TOML: `--pipeline` and
`--request` replace `.pipeline` and `.requests` in every job given, after any
`--patch` files, `--configtable` row and `--config` values have been merged. A job that
varies an overridden key across its configurations (`.pipeline__grid`,
`.requests__grid`, or a `.requests` column in `--configtable`) is rejected, since
the override would make those configurations identical.

```bash
necroflow run --request counts job.toml
necroflow run --pipeline pipeline.py:build --request counts --request qc config.toml
necroflow run --patch quick.toml job.toml
necroflow run --config sample.fastq=/data/s7.fastq.gz --config threads=8 job.toml
necroflow run --configtable samples.tsv job.toml
```

`--invalidate` and `--reap` do not override `.requests` and do not request extra outputs. They only mark matching labels stale when those labels are already in the active requested subgraph. A `reap.toml` file contains top-level named label lists:

```toml
quick = ["counts", "qc"]
```

Use `--shellpath` when a command needs shell-specific syntax such as Bash brace expansion:

```bash
necroflow --shellpath /bin/bash job.toml
necroflow outputs --shellpath /bin/bash job.toml
```

Explicit shell paths affect node hashes for string commands, so `outputs --shellpath PATH` reports the same paths that `run --shellpath PATH` will produce.

`--shellpath` applies to every command rule in the pipeline. If only one rule
needs a particular shell, call that shell from the rule's command instead,
e.g. `bash -c 'set -o pipefail; ...'`, or run a script with a
`#!/usr/bin/env bash` shebang. The rest of the pipeline keeps the default shell.

## Preflight

`necroflow --preflight job.toml` builds the job and plans it like `explain`
(no lock, nothing written), then checks only the calls that would run. Cached
calls are skipped.

| Check | Finding | Level |
|---|---|---|
| A `symlink(...)` input exists and is readable | `NF_EXTERNAL_INPUT_MISSING` | error |
| A program tagged `{tool:NAME}` is on `PATH` (or, with a `/`, is an executable file) | `NF_EXECUTABLE_NOT_FOUND` | error |
| The container runtime (`docker` or `podman`) is on `PATH`, for calls that run in a container | `NF_CONTAINER_RUNTIME_UNAVAILABLE` | error |
| The container image is available locally to that runtime | `NF_CONTAINER_IMAGE_NOT_LOCAL` | warning |

Only programs tagged with `{tool:NAME}` are checked (see
[Rules](rules.md#declaring-programs-with-toolname)); preflight does not try
to parse shell commands. Calls in a container skip the program check, because
their programs live in the image.
Each distinct command template, program, and image is checked once per
invocation, so a loop over many samples costs one lookup per program.
Errors make the command exit with status 1.

## Custom execution reports

Result-copy failures identify the destination and propagate the copy error.
Completed nodes remain cached; failed temporary copies are removed. Once the
destination issue is resolved, rerun the same command to retry publication using
the cached nodes.

```bash
necroflow run --reporter examples/terminal_reporter.py:report job.toml
```

The [terminal example](../examples/terminal_reporter.py) prints a table of rule
states, durations, and output sizes. A reporter receives `(job_label, summary)`:
the expanded job label and a plain Python dict with the same fields as that
job's `results/<job_label>/<datetime>/execution.toml`. It runs once per job after result
copies, `manifest.toml`, and `execution.toml` are written. Cached calls appear
in `summary["rules"]`; they have no command duration. No reporter runs for
`--dry-run`. A callback error propagates and fails the CLI run.

Users can define reporters that send these summaries to task queues or web UIs.
The callback runs synchronously in the CLI process, so a queue integration
should enqueue work there and return promptly.

## Agent usage guide

```bash
necroflow guide
```

Prints the packaged `use-necroflow` skill as Markdown, including a complete
workflow, job TOML, inspection/run commands, and cache troubleshooting. Works
outside a source checkout and does not load workflows or create files.
The source is [SKILL.md](../src/necroflow/skills/use-necroflow/SKILL.md).

## Introspection commands

Render a DAG without running jobs:

```bash
necroflow graph job.toml
necroflow graph --output graph.dot job.toml
necroflow graph --json job.toml
necroflow graph job.toml | dot -Tsvg > graph.svg
```

Text output is Graphviz DOT with parent-to-child edges, Node keys as ids and each RuleCall's
co-outputs in a dashed cluster. Necroflow does not render images itself, so pipe it to Graphviz
`dot` (`-Tsvg`, `-Tpng`, ...).

List requested output paths without running jobs:

```bash
necroflow outputs job.toml
necroflow outputs --json job.toml
```

Print stored provenance for an existing cached output:

```bash
necroflow provenance nodes/rule/provenance_hash/file
necroflow provenance --json nodes/rule/provenance_hash/file
```

### Cleaning the node store

The node store is a cache, so deleting
from it is always safe; the only cost is recomputing what is still needed.

```bash
rm -rf nodes/            # start afresh
rm -rf nodes/old_rule/   # results of a rule you renamed, moved, or removed
```

- Never delete while a run is active: `rm` ignores the node-store lock.
- Partial deletes are fine. A deleted parent is rebuilt on the next run, and its
  consumers stay cached when the rebuilt bytes match what they consumed.
- `results/` holds copies, so deleting nodes never breaks them.
- Old result snapshots (`results/<job>/<UTC time>/`) are never removed
  automatically; `rm -r` the ones you no longer need.

To drop only the intermediate results, no `rm` is needed: run the pipeline again
with `--autoclean`. It works even when everything is already cached, so you can
decide after the fact:

```bash
necroflow run job.toml               # keeps everything
necroflow run --autoclean job.toml   # runs nothing, removes intermediates
# clean  nodes/make_text/0ab0e676…
# done: 2 skipped (up-to-date), 1 cleaned
```

A later run without it rebuilds a removed intermediate, since its folder is
missing; consumers stay cached if the bytes match.

Run preflight checks without executing rules:

```bash
necroflow doctor job.toml
necroflow doctor --json job.toml
```

See [Doctor preflight checks](doctor.md) for its stable issue codes, execution
boundary, filesystem probes, informational findings, and exit semantics.

Explain what would run and why without executing rules:

```bash
necroflow explain job.toml
necroflow explain --node counts job.toml
necroflow explain --json job.toml
```

`explain` reports requested RuleCalls and ancestors in FIFO registration order, nesting all declared output Nodes under each call. It shows predicted workdir, state, command, resources, tri-state `will_run`, and reasons such as `output_missing`, `up_to_date`, `parent_will_run`, `consumed_hash_missing`, `parent_content_changed`, `parent_hash_unchecked`, `parent_undecided`, `forced_invalidation`, `invalidator_changed`, `recipe_changed`, and `incomplete_run`. Descendants of calls that would run remain unknown until real parent bytes exist, unless their own outputs are missing or they are forced, incomplete or recipe-changed.

`explain` never reads whole outputs and never writes the node store. When a parent was edited after its hash was stored, its consumer is reported as `state = "undecided"` with reason `parent_hash_unchecked`, and descendants get reason `parent_undecided`. Run `necroflow run --dry-run` to settle them: it hashes the parent and stores the digest.

## Resource files

```bash
necroflow run --resources workstation.toml job.toml
necroflow explain --resources workstation.toml -c 8 job.toml
```

```toml
[align]
threads = 8

[mokapot]
threads = "all"
```

Tables use exact rule names and may override only declared Resource parameters
or explicitly declared legacy constraints. Precedence is file override, then
explicit rule-call resource keyword, then declaration default. Unknown rule names,
unknown resource keys, incompatible same-name declarations, and invalid quantities
fail before execution. Include only rules present in the compiled jobs.

This file is separate from job config: no grid expansion, metadata, or path enters
node identity. Resource changes reuse cached outputs. `threads="all"` resolves to
`-c`; unit strings use the existing resource parser. Global `-c`/`--constraint`
capacities retain existing scheduler semantics: a request exceeding a capacity may
run alone, rather than deadlocking or being silently reduced.

`graph`, `outputs`, `explain`, `doctor`, and dry runs accept the same option.
Corresponding MCP tools accept a `resources` file-path argument, and likewise
`pipeline`, `requests`, `patches`, `config` and `configtable` for the job overrides. Inspection shows
effective requests; `provenance` shows resources recorded when the output was
executed, which may differ after a cache hit under a new resource policy.
Python users pass a mapping to `DAG(..., resources=...)`; `run()` validates that all
override rule names matched the compiled DAG. Recompile into a new DAG to change
file policy; thread-cap binding is refreshed on each execution.

[Previous: Caching](caching.md) | [README](../README.md) | [Next: Job TOML and Parameter Grids](job-toml.md)
