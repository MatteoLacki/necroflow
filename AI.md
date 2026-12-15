# necroflow AI Notes

For a compact map of the current software surface, start with `docs/features.md`.

## Skills and MCP server

- Usage skill (writing, running and inspecting pipelines, including job
  overrides): `src/necroflow/skills/use-necroflow/SKILL.md`; installed users get
  it from `necroflow guide`; `.claude/skills/use-necroflow/SKILL.md` symlinks it.
- Packaged skills: `src/necroflow/skills/compact-cols/SKILL.md` (Node declaration
  layout), `src/necroflow/skills/migrate-main-pipeline/SKILL.md` (legacy pipelines).
- Repo skills: `.claude/skills/add-a-rule/`, `.claude/skills/necroflow-style/`,
  `.claude/skills/debug-stale-classification/`, `.claude/skills/write-a-scheduler/`.
- MCP server: `src/necroflow/mcp_server.py`, console script `necroflow-mcp`
  (`mcp` extra); see "MCP server" below.

## Glossary

Use these terms consistently in docs, code comments, and discussion.

| Term | Meaning | Status |
|---|---|---|
| provenance folder | `nodes/<rule name>/<provenance_hash>/`: one rule call's outputs plus its `.rip` metadata. `RuleCall.workdir` and the `{workdir}` placeholder are its API names. | current |
| rule name and location | The rule's name plus where it is defined (`Command.location`): `<module>.<qualname>` of a decorated function, e.g. `pipeline.sort_bam`; `__main__` is replaced by the module name the script's file implies (`config._module_name`); built-ins use `necroflow.text_file:<module>.<Type>` / `necroflow.symlink_file:<module>.<Type>`; private `Command._create` rules have location `""`. The provenance folder path keeps only the rule name. | current |
| provenance_hash | Names the provenance folder (identity format v5): rule name and location, every argument value the call used by position (positional inputs, then keyword inputs; defaults filled in, so `f(x)` and `f(x, level=6)` share a folder when the default is 6; parameter names excluded), and parents by `provenance_hash` + output position; nothing about the rule's implementation. Changing a default or appending a new optional parameter moves affected calls to new provenance folders; the old folders stay valid for calls that use the old value. | current |
| recipe | What a call will run, as text (`RuleCall.recipe()`): the unfilled template string (or a built-in's recipe identity), the parameter names in order (names catch a reordered signature, which keeps the same positional provenance and the same template but swaps the bindings), shell path, and container policy (container-capable rules). Stored as `recipe` in `.rip/dependencies.toml` next to the filled-in command; only the unfilled form is compared. A difference makes the call STALE (`recipe_changed`, listing each changed field before/after), reruns it in its existing provenance folder, and is logged as "structure of the call changed". Children wait for the new outputs and rerun only if a content hash changed. Two calls with one provenance folder but different recipes or outputs in one DAG raise at interning. | current |
| commit record | `.rip/dependencies.toml` (`RuleCall.dependencies_file`). Deleted when an attempt starts (`discard_commit`), written last on success; `is_committed` is its presence. Outputs without it come from a failed, interrupted or crashed attempt and are STALE (`incomplete_run`). Replaces the former `.rip/state` file and `compromised_prior_state`. | current |
| content hash | Tagged hash of an output's bytes, `<hasher>:<hex>` (BLAKE3 by default). | current |
| consumed_hash | The parent content hash a child recorded in its `dependencies.toml` when it ran. | current |
| rule_hash | Retired in identity format v5, together with body-AST and Python-version identity. | retired |
| stat signature | SHA-256 over the sorted `(relative path, kind, size, mtime_ns, ctime_ns, inode)` of an output and, for a directory output, every entry below it except `.rip` (`fs.stat_signature`). Stored in `.rip/{filename}.stat` next to `.rip/{filename}.hash`; the stored content hash is trusted only on an exact signature match, otherwise the output is rehashed. An output changed within its filesystem's timestamp tick of being hashed is hashed again after a ~10 ms wait (fine-grained filesystems) or stored without a signature (whole-second timestamps). | current |

Rule (current, must stay true): **mtime never decides whether anything reruns.**
Timestamps serve only to avoid rehashing unchanged outputs, and a timestamp
mismatch can only cause an extra hash, never a reuse.

Current: a rebuilt parent does not rerun its children. Children wait for the
new outputs and rerun only when a parent's content hash differs from their
`consumed_hash`, or when their own outputs are missing, forced, incomplete, or
recipe-changed (those are decided at planning). The former `--reuse-unchanged` flag is gone;
`parent_will_run` now only explains a verdict that is still open.

Current: **no `necroflow gc`; `rm` is documented instead** (`docs/cli.md`,
"Cleaning the node store"). A body edit now reruns in place, so the old `gc`'s
main case (folders orphaned by a changed `rule_hash`) is gone. The remaining leftovers are either still-valid folders
for other argument values, which `gc` cannot judge because it never evaluates job
configs, or folders of renamed/moved rules, visible in `ls nodes/`. Partial deletes are safe
because a rebuilt parent with identical bytes does not rerun its children.
`--autoclean` stays. Revisit only if old-argument
folders pile up (e.g. a "last used" stamp in `.rip` with an age-based prune).

## Code navigation: use Gortex by default

This repo is indexed by the Gortex MCP server. Load the Gortex tools at session
start and use them whenever possible for code queries: locating files and
symbols, reading source, callers/callees, impact analysis, and edits. Fall back
to native Read/Grep/Glob or shell equivalents only when Gortex cannot serve the
step (for example, an unindexed file or an unavailable server), and say so.

### Freshness after native edits

After changing indexed files with anything other than Gortex `edit`/`refactor`
(Edit, Write, sed, `git checkout`/`commit`, Black or other formatters), assume
the graph lags the disk.

- Every `relations`, `trace`, `search` for usages, and `change(operation:"impact")`
  call that follows such an edit in the same task MUST pass `require_fresh:true`,
  `require_exact:true`, and an absolute RFC3339 `wait_deadline` about 10s ahead.
  The deadline is a ceiling: the call returns as soon as the index catches up
  (single-file reindexes observed at under 1s).
- On refusal or `fresh:false`: if `fresh_reason` is `deadline_exceeded`, retry
  once with a fresh deadline; otherwise report the reason and do not act on
  graph-derived callers, usages, or impact.
- Never treat a symbol in a `pending` file as dead or unreferenced.
- Do not use compact/GCX output for these calls; it carries no freshness guarantee.
- File reads need none of this; they verify current disk bytes.

For compact Python node declarations, follow [src/necroflow/skills/compact-cols/SKILL.md](src/necroflow/skills/compact-cols/SKILL.md):
class grouping, aligned field columns, formatter guards, and docstring spacing.

## Dependency decision

Keep `tomlkit`; do not remove or replace it solely to reduce dependency count.
It has no third-party runtime dependencies and supplies TOML writing, grid
semantics, and formatting-preserving config edits. Read the
[decision and removal-cost assessment](docs/development.md#keep-the-tomlkit-dependency)
before revisiting this choice.

## Workflow context

`@workflow` accepts an open Pipeline as the first positional argument and activates
it for synchronous rule calls. Nested decorated calls restore the caller's context,
including after exceptions. Explicit `rule(P, ...)` remains supported and takes
precedence per call. Attribute/item assignments still register all public labels;
return values do not. CLI workflows retain `(P, config) -> None`.

## Subpipelines and finished construction

`P.subpipeline(prefix)` returns a prefixed view over the same root Pipeline.
Attribute and item assignments through the view register qualified labels on
the root, while all views expose the same complete labels and nodes. Prefixes
are canonical non-empty relative POSIX request paths, compose when nested, and
remain outside both fingerprints. Equivalent rule calls through different
views therefore intern to the same canonical Nodes. External input Nodes are
passed explicitly to reusable subworkflow functions.

`P.finish()` freezes the root and every view. Later rule calls fail before
fingerprinting or DAG interning; later bindings and subpipeline creation also
fail. Only the root may finish, root finishing is idempotent, and `P.sinks()`
requires finished construction. The CLI calls `finish()` automatically after
each successful workflow return; direct Python callers call it before selecting
sinks. Pipeline sections were removed.

## Command command placeholders

Command commands are validated when a `Command` is registered. Placeholders are limited to declared input names, declared output names, and built-in command placeholders.

Built-in placeholders:

- `{workdir}` resolves to the call's provenance folder inside the node store, `nodes/{rule}/{provenance_hash}` by default. Use it for tools that need to write side directories or scratch files that should be retained with the cached result. The name `workdir` is reserved and cannot be used as an input or output name.

`{workdir}` is created before the command subprocess starts. Its contents are kept by default. With `autoclean=True`, intermediate provenance folders are removed as whole directories once all active children are up to date, so `{workdir}` side files are cleaned together with declared outputs.

## Command input defaults

Decorated `@command` rules honor Python defaults on scalar/config parameters;
fixed mixed Node/value inputs may also default to one of their non-Node arms.
Defaults are type-checked when the `Command` is declared and expanded before call validation.
Omitted and explicitly equal values intern to the same Node. Pure fixed and
variadic Node inputs, plus managed Node values themselves, must not be defaults.
Built-in `text_file` inputs remain explicit; `symlink(Type, path)` ingests external files.

## Mixed Node/value inputs

A fixed union such as `Bam | str | None` is one positional logical input. A
managed Node selects a Node arm, creates a parent edge, and contributes
lineage. A matching plain value creates no edge and contributes a named canonical
`input_values` entry plus positional order to provenance. Executable bodies
receive typed Nodes or unchanged plain values. Mixed variadic element unions remain unsupported.

## Executable commands and identity v5

`@command` parses a typed declaration with a fixed `outputs(...)` prefix,
ordinary Python logic, exactly one `shell(template)` registration, and a final
return of its output artifacts.
The body runs during graph construction. Templates use shell-quoted placeholders.

Every canonical rule invocation owns one shared `RuleCall`; co-outputs share
its 64-hex provenance hash and once-per-output-root realized command. Paths are `{rule}/{provenance_hash}/{filename}`. Equivalent calls made through
Pipelines sharing a DAG return the same RuleCall and Node objects immediately.

The provenance hash covers rule name and location, arguments by position with
defaults filled in, and parent lineage (provenance hash + output position), using
framed canonical serialization. The recipe (template, parameter names, shell,
container policy) is compared at run time instead. Neither body source nor
Python version is identity. Fingerprinting is framework-owned.

## Variadic Node inputs

`tuple[Node, ...]` declares an ordered variadic Node group and accepts an
actual tuple as one positional rule argument. `Annotated[tuple[Node, ...],
Many()]` defaults to at least one element; `min` and `max` are inclusive and
`max=None` is unbounded. Several groups may coexist with fixed Node inputs.
RuleCall and fingerprint contexts retain named tuples, while `RuleCall.parents`
flattens them in declaration/element order for graph traversal. Templates quote
every group path separately; executable bodies can construct custom layouts. Grouping, order, names,
and `Many` bounds affect the default fingerprint.

## Abstract Node contracts

A `Node` with `filename = None` is an input-only format contract. Rules may
accept it and receive Nodes of concrete subclasses, but every declared output
Node must resolve to a non-`None` filename. `Command` construction rejects
filename-less outputs immediately; output names are not filename fallbacks.

## RuleCall cache

RuleCall is the single cache, state, scheduling, execution, report, and cleanup unit. Requesting one co-output activates all declared outputs; only CLI result copying remains Node-selective. Consumer `dependencies.toml` records `consumed_hash` (tagged `<hasher>:<hex>`, BLAKE3 by default) for every parent Node. Rebuilding a call does not rerun its descendants by itself: a descendant whose only reason is a rebuilt parent waits for the parent's new bytes and stays cached when they match its `consumed_hash`. Autoclean handles executed and cached consumers alike. A stored output hash is trusted only while the output's stat signature is unchanged; timestamps never decide reruns.

Persistent state that changes outside the DAG does not belong in a node workdir: a workdir is a function of its declared inputs, so any identity change gives a fresh empty one. Such state belongs outside the node store, passed in as a path. A `mutable=True` Command flag existed for this until 2026-09-16 and was removed -- it stopped external byte changes from staling consumers, but could do nothing about the workdir itself being discarded whenever identity moved, which is the failure that actually costs work.

## Node invalidators

`Node.invalidator` is optional and defaults to `None`. When set, it is a callable receiving the concrete `Node` and returning a stable `str` token. Necroflow records the token by output name in the `[invalidators]` table of `.rip/dependencies.toml` after a successful run; a run without the invalidator records none, so an old token never vouches for bytes it did not see. During classification, an existing output with a missing or changed token is marked `STALE`; callback exceptions fail fast. The token does not participate in the node fingerprint.

## Path limit checks

`DAG(nodes_dir)` owns the absolute node-store root and every `Pipeline(dag, ...)`
references that registry. Every rule call
computes and validates its full fingerprint and assigns each output's final
absolute path immediately. Path checks cover component byte lengths against
`PC_NAME_MAX` and the full path byte length against `PC_PATH_MAX`, using
`os.pathconf()` on the nearest existing parent. Violations raise during the rule
call, before assignment or execution.

Pipeline item labels may independently be canonical relative POSIX paths, for
example `P["dataset/config"]`. Assignment validates every component against the
portable Linux `NAME_MAX` of 255 encoded bytes, validates the label plus output
filename against `PATH_MAX` 4096, and rejects absolute paths, dot components,
dot-prefixed components, non-canonical separators, and file/directory result
conflicts. These labels only select visible result copies and do not affect
fingerprints. CLI run and outputs commands validate the complete absolute result
paths (with a snapshot-length folder) against the destination filesystem before
execution; copy materialization repeats the check defensively. Doctor reports failures as `NF_RESULT_PATH_INVALID`.

## Scheduling

FIFO RuleCall scheduling is built-in and default. Active calls preserve canonical `DAG.calls` insertion order. Custom three-argument schedulers receive ready calls, remaining calls, and available capped resources.

## Command retries

`@command(..., repeat=N)` sets the maximum number of command attempts,
including the first; the default `repeat=1` does not retry. A failed subprocess
is retried until one attempt succeeds or all `N` attempts fail. Other failures
are not retried. Retries remain one scheduler submission and `repeat` is not a
scheduler resource. V3 identity excludes retry policy.

## CLI forced invalidation

The CLI accepts repeated `--invalidate LABEL` and `--reap NAME` options. Labels resolve to owning RuleCall paths passed through `run(..., forced_stale_call_keys=...)`. Forced invalidation applies only inside the already requested call closure and does not request extra outputs.

## Job config validation

The CLI accepts repeatable `--validation PATH.py:FUNCTION` flags. Each validator is a Python callable receiving the expanded, metadata-stripped job config dict, exactly like the workflow. Validators run after `__grid` expansion and before workflow evaluation; they should raise to reject malformed configs. This is callback-based because raw job TOML can contain grids, so pre-validating the unexpanded file is not equivalent to validating the concrete configs workflows receive.

`necroflow.config.iter_job_configs()` is intentionally validation-free: it yields expanded, metadata-stripped `JobConfig` objects. Python-only callers that want validation should call their validator explicitly inside the `for job in iter_job_configs(...)` loop. Cerberus is an optional extra via `necroflow[validation]`; core necroflow does not import it unless user validator code does.

## Job overrides

Current: a job can be changed without editing its TOML. Precedence, lowest
first: job TOML, `--patch PATCH.toml` files in order, one `--configtable` row,
`--config KEY=VALUE` settings in order, then `--pipeline PATH.py:FUNCTION` and
repeatable `--request LABEL` (which replace `.pipeline` and `.requests`). All
merging happens in `config.iter_job_configs` before `__grid` expansion, so a
patched, tabled or set `x` replaces the job's `x__grid` and vice versa. Patch
paths are taken as given: the user supplies paths, necroflow resolves nothing
inside patch files (decided on purpose). `--config` and table cells parse as TOML
values, else strings; tables are rejected there and belong in a patch (keeps
grid labels readable). `--configtable` (CSV/TSV) columns must name existing job
keys, plain or gridded, so typos fail; metadata keys may be added; empty cells,
ragged rows and repeated columns fail; an optional `id` column names rows,
otherwise `row+N`. A job whose grid or table varies `.pipeline`/`.requests` is
rejected when the matching CLI flag is given. Docs: `docs/job-toml.md`
("Patches and `--config`", "Config tables"), `docs/cli.md`.

## Job TOML key conventions

Current (2026-12-11, user decision): a `__` suffix attaches to an existing key
(`x__grid`); a separate necroflow key starts with a dot (`.pipeline`,
`.requests`, `.extends`, and `.label` inside a grid table, formerly `__label`).
Dot keys must be quoted in TOML (`".label" = "human"`). An old `__label` is no
longer special: it reaches the workflow as an ordinary key.

## Result snapshots without `latest`

Current: `results/<job>/` holds one snapshot folder per publication, named by
its UTC creation time (`%Y-%m-%dT%H-%M-%SZ`, `-N` suffix within a second).
The `latest` symlink was removed on 2026-12-10 (user decision): the newest
snapshot is found by parsing names (`cli._newest_snapshot`), used to skip
unchanged publications and to place `execution.toml`. `outputs`/MCP report
result paths with a literal `<datetime>` (`cli.SNAPSHOT_TOKEN`), because the
folder of a future run cannot be known (a run may also publish nothing).
Since 2026-12-11 each snapshot also holds `<job>.toml` (`JobConfig.job_toml`,
written by `cli._write_job_tomls`): the final config with `.pipeline`/`.requests`,
no grids, so its stem is the job name and rerunning it lands in the same job
folder. Paths stay as written: they resolve from the run folder, not the job
file. The pipeline code is deliberately not copied or versioned (user decision:
that is git's job). Job names `manifest`/`execution` are rejected
(`_SNAPSHOT_FILE_STEMS`).
Old `latest` symlinks in existing results are ignored, not deleted.

## Execution reports

`run()` returns `dict[str, RuleCallExecution]` keyed by each RuleCall stable POSIX relative path. Each event nests every declared output Node key/path and owns call-level duration, result size, state, and cache status. `DAG.run()` stores the same normally returned dict as `dag.last_execution_report`. `.rip/run.toml` and CLI `execution.toml` use the same call unit, so co-output time is never double-counted. Cached calls have no new duration. Call timestamps are taken in the worker thread, so durations exclude coordinator hashing. CLI `execution.toml` reports `cumulative_duration_seconds` (summed), `command_wall_seconds` (overlap counted once), and an `[invocation]` table with `wall_seconds` and `hash_seconds`. Keep-going failures raise `ExecutionFailed` carrying the call-keyed report. Without keep-going, the first failure stops new submissions, calls already running finish and are recorded, and the failure is re-raised. Calls below a failure are `BLOCKED`: never submitted, no report event.

## CLI output roots

The CLI separates hashed node storage from job-facing copies. `--nodes-dir DIR`
controls the node store and defaults to `nodes`; `--results-dir DIR` controls
per-job copied-output folders and defaults to `results`. Manifest keys are exact requested Pipeline
labels. Each manifest entry records the visible path, canonical origin node key,
and content hash. Linux uses `cp -R -P --preserve=links,timestamps --reflink=auto`;
macOS uses `cp -a -c`. Linux copies use destination permission policy without
preserving source ACLs, ownership, or extended attributes. Failed copies are
cleaned up, and their errors identify the destination while completed nodes stay cached.

### CLI JSON node paths

`src/necroflow/cli.py` serializes `outputs.node_relative_path` and the
`relative_path` fields on Nodes in `graph` and `explain` from
`node.relative_path.as_posix()`. These values equal the corresponding node key
and stay relative to the DAG node store. The CLI root spelling may be relative
or a symlink while the DAG root is resolved, so recomputing these fields with
`node.path.relative_to()` against the CLI argument is incorrect.
`tests/test_cli.py::test_json_node_paths_are_relative_to_store` covers default,
relative, absolute, and symlink roots for all three commands.

## Built-in text file rules

`text_file_rule(name, output, input_name="text", encoding="utf-8")` returns a single-output rule that writes a string config value directly to the output file. It is intended for large tool configs that come from job TOML tables, e.g. serialize `config["sage"]` with `json.dumps(..., sort_keys=True, indent=2) + "\n"` and pass it as `text`.

Text-file rules do not run a shell command. The executor calls the built-in materializer, which avoids quoting problems and command-line length limits from `printf`-style config dumping. Their recipe records the stable writer identity (`necroflow.text_file/v1:...`) instead of command text; the string payload enters the provenance hash as an ordinary argument.

## Config update helper tool

`necroflow-config-set` is a packaged console script implemented in `necroflow.tools.config_set`. It copies a `.toml` or `.json` config, reads a dotted source field from another TOML/JSON config, writes that value to a dotted target field, and saves using the same extension as the copied input. Missing target tables are created; missing source fields and input/output extension mismatches fail. Use this as a normal rule command when runtime file content should influence a downstream tool config without dynamic Python DAG expansion.

## Canonical template and CLI inspection

`necroflow init DIR` copies the packaged canonical workflow from `src/necroflow/templates/canonical`. Keep that template byte-for-byte aligned with `examples/canonical`, which is the browsable reference copy in the repo. The template demonstrates the CLI-first shape: `pipeline.py`, `job.toml`, optional `job_grid.toml`, `schema.py`, `reap.toml`, and small input fixtures.

The CLI has subcommands while preserving legacy direct runs: `necroflow JOB.toml` and `necroflow --nodes-dir nodes JOB.toml` are coerced to `necroflow run ...`. Introspection commands support agent-friendly JSON: `necroflow graph --json JOB.toml` (plain `necroflow graph` prints Graphviz DOT text, rendered by piping to `dot -Tsvg`) [TGF was dropped on 2026-12-11 by user decision: `.rip/graph.dot`, `str()`/`save()` of DAG and Pipeline, and `graph` all emit DOT, and `--dot` was removed], `necroflow outputs --json JOB.toml`, and `necroflow provenance --json PATH`. `necroflow doctor [--json] JOB.toml` performs preflight checks and emits stable `NF_*` issue codes. `necroflow explain [--json] [--node LABEL] JOB.toml` reports ordered RuleCalls with nested output Nodes. Descendants of calls that would run remain unknown (`state` and `will_run` null, reason `parent_will_run`) until real parent bytes exist, unless their own outputs are missing or they are forced, incomplete or recipe-changed. `explain` never reads whole outputs: a consumer of a parent edited after its hash was stored is `undecided` (reason `parent_hash_unchecked`, descendants `parent_undecided`) until a real run or dry run rehashes the parent and stores its digest.

Package version is exposed as `necroflow.__version__`; `pyproject.toml` reads it dynamically via setuptools. Packaged data must include `templates/canonical/*` so `necroflow init` works after installation.

## Constraint command placeholders

Command constraints can be interpolated into command templates. `{threads}` always resolves: it uses the declared `threads` constraint or defaults to `1`. Other direct placeholders, such as `{ram}` or `{gpu}`, are allowed only when that constraint is declared. `{constraint:name}` forces a constraint lookup and is useful when a normal config input has the same name, e.g. `{threads}` can remain the config value while `{constraint:threads}` is the scheduler thread requirement. Command-facing values are raw declared constraint values (`"32Gi"` stays `"32Gi"`); executor resource accounting uses parsed integer values via `RuleCall.resources`, i.e. `Command.resources_for(thread_cap)`, the one place that resolves `threads="all"`.

## Container execution

`{env}:` at the start of a command runs it in a container when `env` is annotated
`Container`; callbacks return the literal prefix. `Container` is read-only config,
so runtime, image, platform, and run args are lineage. See
`docs/rules.md#container-execution`. Runtimes are Docker and Podman; Apptainer is
not implemented.

Podman (2026-12-15): `nf.Docker` was renamed `nf.Container` with a `runtime`
argument. The `runtime` key is stored only for Podman so Docker identities are
unchanged (class names do not enter fingerprints); Podman results deliberately
never reuse Docker cache entries. Podman's default run args add
`--userns=keep-id`: without it rootless Podman writes as a subordinate host ID
and gets `Permission denied` in the workdir. Verified with rootless Podman 4.9.3:
real execution, exit codes, and Ctrl-C (which, as with Docker, waits for the
running container to finish).

## Shellpath

`Pipeline(..., shellpath=PATH)` and CLI `--shellpath PATH` choose the executable
shell via `subprocess.run(..., shell=True, executable=PATH)`. The default
remains Python's normal `shell=True` behavior and is not fingerprint-salted.
Explicit shellpaths are normalized, stored directly on each command
`RuleCall`, included in all command-rule fingerprints, and written to
provenance. Built-in materializers remain unaffected. The shell selection is
immutable for the lifetime of a compiled pipeline; there is no late key
rebuild.

## MCP server

`src/necroflow/mcp_server.py` (optional `mcp` extra, console script
`necroflow-mcp`) exposes `graph`, `outputs`, `explain`, `doctor`, and `provenance`
as MCP tools. Transport defaults to stdio (spawned as a child process, reachable
only by whatever spawned it); `--transport http [--host H] [--port P]` instead
binds a `streamable-http` server (default `127.0.0.1:8000`) with no built-in
auth — fine for local dev, don't bind beyond localhost without adding one. Each
tool calls the matching `cli.py` payload builder
(`_graph_payload`, `_outputs_payload`, `_explain_payload`, `_doctor_payload`,
`_provenance_payload`) in-process — same dicts the CLI's `--json` flag prints, no
subprocess or JSON-text round trip. `_build_parser().parse_args(...)` still builds
the `args` namespace those functions expect, so CLI-flag defaults (hasher, thread
cap, shellpath, ...) stay the single source of truth instead of being duplicated
here. `SystemExit` from the CLI layer is caught and re-raised as `RuntimeError` —
letting it propagate would look like an unhandled `BaseException` to the MCP
runtime and could take the whole server process down over one bad job path.

`graph`, `outputs`, `explain` and `doctor` accept the job overrides as
arguments (`pipeline`, `requests`, `patches`, `config`, `configtable`), plus
`resources`; `_root_args` turns them into the matching CLI flags.

`run` is deliberately not exposed: it executes, and an
MCP tool-call approval shows structured args, not the shell command that's about
to run — unlike Bash, which shows the real command before approval. Execution and
deletion stay on the CLI.

The official Python SDK renamed its high-level API between major versions:
`mcp.server.fastmcp.FastMCP` (v1) became `mcp.server.mcpserver.MCPServer` (v2).
The `mcp` extra pins `mcp>=2`; if a future contributor's local install still
resolves the old `fastmcp` module path, they're on v1 and need to upgrade.

## Executable shell construction

Bare `@command` analyses a fixed prefix of `outputs(...)` assignments and the
input/config/resource signature. Its original function executes once per user
call during graph construction. `construction.py` provides a ContextVar-backed
Construction and public shell; no AST-generated closures remain.

Validate bindings and apply resource overrides before construction. Compute the
provenance hash and final artifact paths from the fixed schema/input lineage;
create an unregistered RuleCall. outputs() retrieves precreated typed artifacts.
shell(template) registers exactly one nonempty template. Validate its Docker prefix,
placeholders, and the exact returned artifacts before DAG interning. Always reset
the construction context in finally. Commands inside command bodies are rejected;
composition belongs in workflows. Repeated calls execute bodies again but intern
canonical artifacts. Failed bodies leave no DAG call or framework-created files.

The recipe is the template the body builds, compared with the recorded one at
run time. Resource defaults/values are excluded from the provenance hash, but a
resource value baked into the template (f-string) is part of the recipe; ordinary
config remains hashed. Baked-in absolute node-store paths are recorded in the
recipe as `<nodes>/...` (`NODES_TOKEN`), so moving `nodes/` reruns nothing. Resource branches must preserve semantic results
and output schema. Resource[int/float/str] values resolve before body execution;
float requests/caps and memory_bytes are supported. Executable declarations reject
threads="all"; use a concrete integer. Caps cannot replay construction decisions.

Templates render once with shell quoting. F-string doubled braces preserve
placeholders; literal shell braces must be doubled in the resulting template.
Artifact arguments stay typed; .path is available without implying file existence.
Inspection also executes bodies: prints go to the Python process, not subprocess
logs. Helper, global, and environment state matter only through the built template.

Built-in text/symlink rules keep private construction and are located by their
output Node type. All public user commands use executable declarations.

## Typed external-file shorthand

Use `symlink(Type, path)` in workflows, or `symlink(Type, path, pipeline=P)`
with an explicit owner. The `@symlink_file` decorator is removed. The helper
compiles `symlink_<TypeName>` through `symlink_file_rule(...)` with config input
`path` and output `file`; qualified type identity, filename, and path text enter
normal hashing. Labels and call sites do not. Construction creates no files.
Migrating a named decorator to this generated rule can change provenance folders.
