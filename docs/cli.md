# Command-Line Interface

[Previous: Where Outputs Live and Caching](caching.md) | [README](../README.md) | [Next: Job TOML and Parameter Grids](job-toml.md)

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

```bash
necroflow [--nodes-dir nodes] [--results-dir results] [-c N|all] \
          [--constraint KEY=VALUE ...] [--keep-going] [--autoclean] [--dry-run] [--preflight] \
          [--invalidate LABEL ...] [--reap NAME ...] [--reap-file PATH] \
          [--validation PATH.py:FUNCTION ...] [--scheduler NAME|PATH.py:FUNCTION] [--shellpath PATH] \
          [--hasher NAME|PATH.py:CLASS] [--reporter PATH.py:FUNCTION] \
          [--long-names] [--reuse-unchanged] \
          JOB.toml [JOB2.toml ...]
```

| Flag | Meaning |
|---|---|
| `--nodes-dir DIR` | Hashed node output store (default: `nodes`). |
| `--results-dir DIR` | Per-job copied outputs and manifests (default: `results`). |
| `--outdir DIR` / `-o DIR` | Compatibility alias that uses one directory for both canonical node outputs and result copies. Cannot be combined with `--nodes-dir` or `--results-dir`. |
| `-c N` / `-call` | Thread cap — integer or `all` (default: all CPUs). |
| `--constraint KEY=VALUE` | Additional resource cap. Repeatable. Accepts SI/binary suffixes. |
| `--keep-going` / `-k` | Continue past failures; collect all errors at the end. |
| `--reuse-unchanged` | Allow cached consumers to survive a parent rebuild when output bytes match. By default, rebuilding a call reruns all active descendants. Also supported by `explain` and dry runs. |
| `--autoclean` | Delete orphan outputs and intermediate rule-call directories, including `{workdir}` side files. |
| `--dry-run` / `-n` | Show what would run without executing. |
| `--preflight` | Check that the calls which would run have what they need from outside (external input files, programs, Docker), then exit without running anything. See [Preflight](#preflight). |
| `--invalidate LABEL` | Force an already-requested pipeline label to rerun. Repeatable. |
| `--reap NAME` | Force labels listed under `NAME` in `reap.toml` to rerun. Repeatable. |
| `--reap-file PATH` | TOML file for named invalidation sets (default: `reap.toml`). |
| `--validation PATH.py:FUNCTION` | Validate each expanded job config with a Python callable. Repeatable. |
| `--scheduler NAME|PATH.py:FUNCTION` | Run-only scheduler: `fifo` (default) or a local three-argument RuleCall callable. |
| `--hasher NAME|PATH.py:CLASS` | Output content hasher: `blake3` (default), `sha256`, or a local class with `name` and `hash_path(path, threads)`. Switching makes every consumer rerun once. |
| `--reporter PATH.py:FUNCTION` | Call a local Python function for each job's completed execution summary. Run only. |
| `--shellpath PATH` | Executable shell for string commands, e.g. `/bin/bash`. Defaults to Python's system shell behavior. |
| `--long-names` | Use full nested parameter paths in generated job/result labels (`job__ref+hg38`) instead of the default short, deduplicated form (`job__hg38`). See [Job TOML and Parameter Grids](job-toml.md). |

```bash
necroflow --invalidate counts job.toml
necroflow --reap quick --reap-file reap.toml job.toml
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

## Preflight

`necroflow --preflight job.toml` builds the job and plans it like `explain`
(no lock, nothing written), then checks only the calls that would run. Cached
calls are skipped.

| Check | Finding | Level |
|---|---|---|
| A `symlink(...)` input exists and is readable | `NF_EXTERNAL_INPUT_MISSING` | error |
| A program tagged `{tool:NAME}` is on `PATH` (or, with a `/`, is an executable file) | `NF_EXECUTABLE_NOT_FOUND` | error |
| Without tags, the first word of the command is on `PATH` | `NF_EXECUTABLE_NOT_FOUND` | warning |
| `docker` is on `PATH`, for calls that run in Docker | `NF_DOCKER_UNAVAILABLE` | error |
| The Docker image is available locally | `NF_DOCKER_IMAGE_NOT_LOCAL` | warning |

The first-word guess is a fallback: pipes, wrappers such as `time` or `env`,
and shell syntax can fool it, so tag programs with `{tool:NAME}` when it
matters (see [Rules](rules.md#declaring-programs-with-toolname)). Calls in
Docker skip the program check, because their programs live in the image.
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
job's `results/<job_label>/execution.toml`. It runs once per job after result
copies, `manifest.toml`, and `execution.toml` are written. Cached calls appear
in `summary["rules"]`; they have no command duration. No reporter runs for
`--dry-run`. A callback error propagates and fails the CLI run.

Users can define reporters that send these summaries to task queues or web UIs.
The callback runs synchronously in the CLI process, so a queue integration
should enqueue work there and return promptly.

Fingerprinting is framework-owned. A job containing `.fingerprint` is rejected.

## Agent usage guide

```bash
necroflow guide
```

Prints the packaged `use-necroflow` skill as Markdown, including a complete
workflow, job TOML, inspection/run commands, and cache troubleshooting. Works
outside a source checkout and does not load workflows or create files.
The source is [SKILL.md](../src/necroflow/skills/use-necroflow/SKILL.md).

## Project scaffolding

Create a starter workflow with:

```bash
necroflow init my-workflow
```

The command copies the canonical template into `my-workflow`. It refuses to write into a non-empty directory unless `--force` is passed.

## Introspection commands

Render a DAG without running jobs:

```bash
necroflow graph job.toml
necroflow graph --output graph.tgf job.toml
necroflow graph --json job.toml
necroflow graph --dot job.toml | dot -Tsvg > graph.svg
```

Text output uses Trivial Graph Format with parent-to-child edges. `--dot` writes Graphviz DOT
text instead, with Node keys as ids and each RuleCall's co-outputs in a dashed cluster; Necroflow
does not render images itself, so pipe it to Graphviz `dot` (`-Tsvg`, `-Tpng`, ...).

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

Delete cache entries that cannot have been produced by the current collection
of pipeline rules:

```bash
necroflow gc --nodes-dir nodes --gc-rules-script gc_rules.py
necroflow gc --nodes-dir nodes --gc-rules-script gc_rules.py -y
```

The script states the preserved scope explicitly as a non-empty list of `Command`
objects:

```python
from pipeline import align, count_reads, prepare_reference

rules = [align, count_reads, prepare_reference]
```

Any expression producing that list works, so rules built by `text_file_rule`,
`symlink_file_rule`, or the `command(...)` factory and stored in a container are
declared with `rules = list(REGISTRY.values())`. A renamed or deleted rule makes
the script fail at import, which is deliberate: silent under-discovery is the
one failure mode that deletes live nodes.

GC prints provenance-incompatible rule-call directories and folders that fail
the current layout or metadata checks in separate batches, followed by their
total size. It then asks `Delete these directories? [y/N]`; `-y` skips
confirmation. The node-store lock is held while scanning and deleting. Command
malformed or non-current folders are not. A current local rule call is also
deleted when its recorded provenance descends from an obsolete parent rule. GC
has no job TOML dependency and never evaluates concrete job configurations.

A rule *name* present in the node store but absent from `rules` is reported
under `Rules absent from ...` and preserved, together with everything descending
from it — an undeclared name is a forgotten import far more often than a deleted
rule. Pass `--prune-unknown-rules` to collect those nodes once the deletion is
genuinely intended.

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

`explain` reports requested RuleCalls and ancestors in FIFO registration order, nesting all declared output Nodes under each call. It shows predicted workdir, state, command, resources, tri-state `will_run`, and reasons such as `output_missing`, `up_to_date`, `parent_will_run`, `consumed_hash_missing`, `parent_content_changed`, `parent_hash_unchecked`, `parent_undecided`, `forced_invalidation`, `invalidator_changed`, and `compromised_prior_state`. Descendants of calls that would run are also marked to run by default. With `--reuse-unchanged`, those descendants remain unknown until real parent bytes exist.

`explain` never reads whole outputs and never writes the node store. When a parent was edited after its hash was stored, its consumer is reported as `state = "undecided"` with reason `parent_hash_unchecked`, and descendants get reason `parent_undecided`. Run `necroflow run --dry-run` to settle them: it hashes the parent and stores the digest.

[Previous: Where Outputs Live and Caching](caching.md) | [README](../README.md) | [Next: Job TOML and Parameter Grids](job-toml.md)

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
Corresponding MCP tools accept a `resources` file-path argument. Inspection shows
effective requests; `provenance` shows resources recorded when the output was
executed, which may differ after a cache hit under a new resource policy.
Python users pass a mapping to `DAG(..., resources=...)`; `run()` validates that all
override rule names matched the compiled DAG. Recompile into a new DAG to change
file policy; thread-cap binding is refreshed on each execution.
