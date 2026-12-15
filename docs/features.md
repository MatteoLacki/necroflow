# Features

[Previous: README](../README.md) | [README](../README.md) | [Next: Where Outputs Live](outputs.md)

<!-- Extending this page: one feature per bullet, one line, under the matching
heading and nested under its parent feature. Put code in backticks. Rewrite or
delete the bullet a change makes wrong instead of adding a variant. Current
behaviour only: history and reasoning belong in AI.md. -->

A compact map of what necroflow does today.

## Core model

- Node typed file/artifact classes
- Node subtype families for format contracts
- Node union inputs for alternative type contracts
- fixed mixed Node/value unions with runtime parent selection
- Node typed output/edge/result selectors
- `RuleCall` as the unit of identity, cache, state, execution, report, cleanup
- Module-level rule declarations
  - bare `@command`: typed signature, `outputs(...)` prefix, one `shell(...)`, return outputs
  - `@command(repeat=N, **constraints)` execution options
  - built-in file helpers: `text_file(Type, text)` / `symlink(Type, path)`
  - explicit built-in factories: `text_file_rule` / `symlink_file_rule`
  - lint-clean `name = outputs(Node)` declarations
  - annotated signature is the complete input schema
  - filename-less abstract input contracts; explicit output filenames
  - scalar/config and mixed-value defaults with explicit Node dependencies
  - ordered `tuple[Node, ...]` variadic inputs
  - optional inclusive `Many(min=..., max=...)` bounds
  - multi-output rules
  - co-outputs cached and executed together per `RuleCall`
  - Constraints: threads, ram, custom resources
  - `Resource[int|float|str]` parameters: scheduling quantities outside identity
  - `threads="all"` reserves the full execution thread cap
  - `repeat=N` permits up to N subprocess attempts, including the first
  - built-in `text_file` rules for generated config files
  - built-in symlink ingestion for content-tracked external inputs
- Pipeline
  - references a shared DAG and owns the shellpath
  - `@workflow` supplies scoped Pipeline ownership for `rule(...)` calls
  - explicit `rule(P, ...)` supported anywhere; overrides the scoped owner
  - nested workflows restore context; ordinary helpers inherit it
  - explicit attribute/item node registration in one label namespace
  - canonical relative POSIX path labels for nested visible results
  - early label byte-limit and file/directory conflict rejection
  - local aliases for manifests and requests
  - prefixed shared-state views via `P.subpipeline(...)`
  - root `P.finish()` freezes construction; CLI calls it after workflow return
  - conditional Python pipeline construction
- DAG
  - owns the node store and canonical RuleCall registry
  - immediate shared-node interning across Pipelines
  - requested target nodes
  - Graphviz DOT graph rendering / save

## Commands

- input/output path placeholders
- independently shell-quoted expansion of variadic input groups
- config placeholders
- `{workdir}` retained side-output directory
- constraint placeholders
  - `{threads}`, default 1
  - `{ram}` and other declared constraints
  - `{constraint:name}` forced constraint lookup
- escaped literal shell braces via `{{...}}`
- static shell templates
- ordinary Python in the body builds the template before `shell(...)`
- configurable shellpath
- container execution via leading `{env}:` prefix
  - `Container(image@sha256, platform, run_args, runtime)` config value
  - `runtime="docker"` (default) or `"podman"`; runtime enters provenance
  - per-runtime default run args, overridable; `{uid}/{gid}` expanded at launch
  - rootless Podman defaults add `--userns=keep-id`
  - read-only input binds at node paths, writable workdir
  - `container_policy` in the recipe of container-capable rules

## Caching and paths

- rebuilt parents rerun children only when their output bytes change
- lineage-addressed node paths
- v5 provenance hash: rule name and location, positional arguments, parent lineage
- recipe stored in `.rip` and compared; a change reruns the call in place
- full 64-character provenance path component
- filesystem cache as source of truth
- framework-owned recipe- and lineage-aware identity
- shellpath included in the recipe; the resolved `/bin/sh` when none is given
- path length validation
- destination-filesystem result-path preflight before copying
- output content hashes trusted while their stat signature is unchanged
- consumed parent content-hash metadata (BLAKE3 default, SHA-256, or custom hasher)
- invalidator tokens on Node
- `.rip` metadata directories

## Execution engine

- parallel execution
- resource caps
  - threads cap
  - ram/custom resource caps
  - SI/binary resource parsing
- scheduler protocol
  - ready RuleCalls, remaining RuleCalls, available capped resources
- FIFO scheduler default using RuleCall insertion order
- custom schedulers
  - Python callables can implement resource-aware ordering policies
- per-run cache verdicts and runtime phases
- dry-run classification with parent-hash refresh
- keep-going failure mode
- fail-fast drains running calls and records them
- failed/interrupted state tracking, blocked descendants
- incomplete-run reruns
- missing-output detection
- job logs
- execution reports
  - `.rip/run.toml` RuleCall-local runtime stats
  - `results/<job>/<datetime>/execution.toml` per-run summaries
  - custom per-job summary callbacks via `--reporter path.py:function`
  - duration and output-size accounting
- output/provenance graph writing
- exclusive node-store lock through execution and CLI result publication
- autoclean
  - orphan cleanup
  - intermediate cleanup

## CLI

- `--scheduler` selector
  - fifo default
  - local Python callable
- legacy/default run form: `necroflow job.toml`
- explicit run subcommand
- init subcommand
  - canonical starter workflow scaffold
- guide subcommand (packaged agent usage skill)
- graph subcommand, Graphviz DOT text (pipe to `dot -Tsvg`)
  - `--json` machine-readable graph
- outputs subcommand
  - `--json` requested output paths
- provenance subcommand
  - `--json` metadata payload
- doctor subcommand
  - stable `NF_*` preflight issue codes
- explain subcommand
  - ordered RuleCalls, nested outputs, tri-state why-run reasons
- output root options
  - `--nodes-dir`
  - `--results-dir`
- execution options
  - `--resources FILE`: per-rule overrides, file > call > default, strict names
  - `-c N` / `-c all` (default: all CPUs)
  - `--constraint`
  - `--keep-going`
  - `--autoclean`
  - `--dry-run`
  - `--preflight` (external inputs, `{tool:NAME}` programs, container runtimes and images)
  - `--hasher blake3|sha256|path.py:class`
  - `--reporter path.py:function`
  - `--shellpath`
- invalidation options
  - `--invalidate`
  - `--reap`
  - `--reap-file`
- config validation option
  - `--validation path.py:function`
- `--long-names` for full parameter paths in generated result labels
- companion tools
  - `necroflow-config-set` for TOML/JSON open-update-save steps
  - `necroflow-count-loc` for source line counts

## Job TOML

- `.pipeline` workflow reference
  - `--pipeline PATH.py:FUNCTION` takes precedence for every job given
- CLI-supplied Pipeline via `build_workflow(P, config) -> None`
- `.requests` target selection; defaults to all labelled sinks
  - repeatable `--request LABEL` takes precedence for every job given
  - a job varying an overridden key (grid or config-table column) is rejected
- metadata-stripped config passed to workflow
- `__grid` expansion, including metadata keys such as `.pipeline__grid`
  - list-valued parameters grid as lists of lists, one inner list per run
- `.extends` table inheritance within one job TOML
- `--patch PATCH.toml` merged over every job before grid expansion; `x` replaces `x__grid` and vice versa
- `--config KEY=VALUE` sets one value in every job, as in Snakemake; dotted keys, TOML values, applied after patches
  - values and arrays of values only; tables go in a `--patch` file
- `--configtable TABLE.csv|TABLE.tsv` runs every job once per row, crossed with the job's grids
  - columns must be existing job keys (metadata keys may be added); empty cells are errors
  - optional `id` column names rows, otherwise `row+1`, `row+2`, ...
- multiple job files
- short deterministic combo labels; `--long-names` includes full parameter paths
  - string grid values named by the tokens that tell them apart (`s1`, `s2` for `/data/s1.fastq.gz`, `/data/s2.fastq.gz`)
  - `".label"` names an alternative in an array-of-tables grid
- duplicate job and expanded result-label rejection

## Validation

- repeatable CLI validators
- validators run after grid expansion
- validators receive concrete config dict
- Python API leaves validation to caller loop

## Outputs and provenance

- real node outputs under node store
- per-job requested-output copies (reflink/clone when available)
- result snapshots named by UTC creation time, unchanged runs publish nothing
  - `outputs` shows `<datetime>` in place of the snapshot folder
- `manifest.toml` with paths, origin node keys, and content hashes
- `execution.toml` for requested rule calls, outputs, summed and wall runtime, and hashing time
- `<job>.toml` with the job's final config, rerunnable as the same job
- `dependencies.toml` with consumed parent hashes
- content hash files
- invalidation token files
- `job.log`
- `run.toml` runtime stats
- `graph.dot` ancestor DAG (Graphviz DOT)
- provenance CLI display
- node-store cleaning documented as plain rm (no gc command)

## MCP server (optional, mcp extra)

- console script: `necroflow-mcp`
- `--transport` stdio (default) or http (`--host`/`--port`, streamable-http)
- read-only tools: graph, outputs, explain, doctor, provenance
  - job tools take `pipeline`, `requests`, `patches`, `config`, `configtable` overrides
- run deliberately excluded — execution stays on the CLI

## Examples and docs

- canonical workflow
- packaged init template
- CLI manual
- doctor manual
- job TOML/grid manual
- config validation manual
- rules/manual API docs
- command-call lifecycle manual
- generated config files manual
- caching manual
- output layout manual
- executor manual
- scheduler manual
- development guide
- release checklist
- packaged agent usage skill (`necroflow guide`)

## Packaging

- pyproject setuptools package
- console script: necroflow
- console script: `necroflow-config-set`
- console script: `necroflow-count-loc`
- console script: `necroflow-mcp` (requires mcp extra)
- dynamic version from `necroflow.__version__`
- package data for canonical templates
- optional validation/mcp/dev extras

## Not implemented

- cluster / cloud backends

[Previous: README](../README.md) | [README](../README.md) | [Next: Where Outputs Live](outputs.md)
