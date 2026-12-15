# Executor

[Previous: Generated Config Files](generated-config-files.md) | [README](../README.md) | [Next: Scheduler Protocol](schedulers.md)

Necroflow plans, caches, schedules, executes, reports, and cleans one canonical `RuleCall` at a time. A `Node` identifies one typed output and one graph edge; it is not an execution unit.

## Lifecycle

After a workflow returns:

```python
P.finish()
dag.require(P.sinks())  # or explicitly selected output Nodes
report = dag.run()
```

`P.finish()` freezes construction. `dag.require(...)` selects visible endpoints. `run()` acquires `nodes/.rip/necroflow.lock`, builds the required RuleCall closure, classifies available calls, schedules work, optionally copies CLI results through `on_complete`, then releases the lock.

Equivalent invocations intern eagerly into one canonical RuleCall. RuleCall insertion order is therefore stable and supplies FIFO order.

Progress lines (`start`, `done`, `failed`, the summary) go to the `necroflow` logger. The CLI gives it a terminal handler; the library never configures logging. A script calling `dag.run()` sees them after `logging.basicConfig(level=logging.INFO)` or `necroflow.logger.setup()`.

## One call, several outputs

Requesting any output Node activates its complete RuleCall. Every declared output:

- shares one identity, workdir, state, command, scheduler submission, and report event;
- is validated after execution;
- is hashed and retained in the node store;
- is deleted only with the complete call workdir.

Only explicitly requested Nodes are copied into `results/`. This separates whole-call caching from user-visible result selection.

If any declared output is missing, the whole call is `MISSING`. Exit zero with any declared output absent is failure.

## Required closure and orphans

Planning starts from `dag.required_nodes`, converts each Node to its RuleCall, then follows `parent_calls`. Active calls retain canonical DAG registration order.

Compiled calls outside this closure are inactive. Inactive calls with an existing workdir are listed in `plan.orphans`; absent inactive calls are ignored. Orphans never run. With `autoclean=True`, their whole workdirs may be removed.

Identity uses `call.relative_path` and `node.relative_path`, never `id()`.

## Cache classification

Classification gives a call one `Verdict` (`necroflow.planning.Verdict`):

```text
MISSING, STALE, UP_TO_DATE, UNDECIDED
```

Verdicts and their reasons belong to the invocation's `ExecutionPlan` (`plan.verdicts`, `plan.reasons`), not to the RuleCall, so `explain` and a run over the same DAG never share state. `UNDECIDED` arises only when untrusted parents may not be hashed, i.e. in `explain`.

Planning is one pass in registration order, which is topological because a call is interned after the calls producing its inputs. Descendants of a call that will run remain unclassified, with reason `parent_will_run`, unless a reason of their own already decides them: absent outputs (`MISSING`), forced invalidation, an incomplete last run, or a changed recipe (`STALE`). After each parent finishes, the executor classifies the open children against final parent bytes, so identical bytes keep them cached. Execution still waits for every parent to succeed.

An available call is:

- `MISSING` when any declared output is absent;
- `STALE` when forced, incomplete, recipe-changed, invalidator-changed, or parent-content evidence requires replay;
- otherwise `UP_TO_DATE`.

How parent hashes are compared, when outputs are reread, and how invalidators
work is described in [Caching](caching.md#content-hashers).

## Forced invalidation

`forced_stale_call_keys` contains canonical RuleCall paths. A forced active call becomes stale. It does not add new requirements; inactive calls stay inactive.

CLI `--invalidate LABEL` and `--reap NAME` resolve selected Nodes to owning call keys.

## Runtime state machine

Each active call has one `Phase` (`necroflow.executor.Phase`), owned by the run's `Execution` object:

```text
WAITING --all parents DONE--> classify
  verdict UP_TO_DATE        --> DONE (cached)
  verdict MISSING / STALE   --> READY -> RUNNING -> DONE
                                                 |-> FAILED
                                                 |-> INTERRUPTED
WAITING --an ancestor FAILED or INTERRUPTED--> BLOCKED
```

Entering `RUNNING` deletes `.rip/dependencies.toml`; success writes it again, last. Failed and interrupted calls are left without it; cached and blocked calls keep theirs. A blocked call is never submitted, gets no report event, and is counted as blocked in the run summary.

## Scheduling

Protocol:

```python
def scheduler(
    ready: list[RuleCall],
    remaining: list[RuleCall],
    available_resources: dict[str, int],
) -> list[RuleCall]: ...
```

`ready` contains runnable calls. `remaining` contains every waiting or ready call: not done and not running. `available_resources` contains remaining capacity for capped resources. The executor consults the scheduler whenever at least one call is ready and no failure has stopped the run.

Returned value must be a list containing only ready calls, without duplicate call keys. Invalid selections fail before submission. Returning no calls while nothing runs ends scheduling; the executor logs a warning naming the calls left ready.

`fifo_scheduler` is sole built-in and default. It preserves RuleCall registration order. CLI accepts `--scheduler fifo` or `--scheduler path.py:callable`.

See [Scheduler Protocol](schedulers.md).

## Resources and parallelism

Default cap is `threads = os.cpu_count()` (`rules.default_thread_cap()`). `resource_caps` overrides or adds caps. Uncapped resources do not limit admission. `hasher` selects the output content hasher (default BLAKE3); see [Caching](caching.md#content-hashers).

A rule declaring `threads="all"` resolves against the run's thread cap: `run()` and
`cli explain` call `DAG.bind_thread_cap(cap)` before scheduling or resolving commands,
so `RuleCall.resources["threads"]` and the realized command reflect the actual cap for
that run. `Command.resources_for(cap)` is the one place that resolves `"all"`; an unbound
call, and `Command.resources`, use the default cap. See [Rules](rules.md#resources).

Scheduler order is priority, not guaranteed start order under resource pressure. Executor admits selected calls whose capped resource totals fit (`ResourcePool`). When nothing runs, one oversized call may run alone to prevent deadlock.

Resources remain reserved across retries.

## Runner and retries

`rule_call_runner(call, log_path)` executes one complete call. The default is `necroflow.runners.run_call`, which invokes a Python materializer or realizes and runs one shell command. Output and error go to `<workdir>/.rip/job.log`.

`runners.attempt` calls the runner in a worker thread and returns an `Outcome`: start and finish timestamps plus the error, if any. Exit code and interruption (a negative exit code) are read from that `Outcome`, so the coordinator never inspects exception types.

When the realized command selects a `Container` input (see [Container execution](rules.md#container-execution)), `run_call` launches `docker run` or `podman run`, per the value's runtime, with argv from `necroflow.containers.container_argv` instead of a host shell. Exit codes, retries, logs, and missing-output checks are unchanged. Cached calls launch nothing and pull nothing. A custom `rule_call_runner` owns whatever it replaces, including container launch.

`repeat=N` permits at most N command attempts within one scheduler submission. Only `subprocess.CalledProcessError` retries. Materializer errors, missing outputs, runner bugs, and metadata errors do not.

Necroflow has no command timeout: a command that hangs keeps the run waiting. To limit one, wrap it in the template, for example `timeout 600 mytool {inp} > {out}`. On expiry `timeout` exits 124, an ordinary failure that `repeat` retries. Editing the template is a recipe change, so adding or removing the wrapper reruns the call in place (see [caching](caching.md)). In a container rule, put `timeout` in the container's command (the image must provide it), because killing the host's `docker run` client leaves the container running.

## Successful completion

After runner success, executor:

1. validates every declared output;
2. writes `graph.dot`;
3. writes `run.toml`;
4. writes output hashes, then `dependencies.toml` (with invalidator tokens) last;
5. records one `RuleCallExecution`;
6. optionally cleans eligible parent calls;
7. classifies the call's children.

A missing output or a metadata error in steps 1–5 fails the call like a failed command.

Shared metadata:

```text
<workdir>/.rip/
  dependencies.toml
  <filename>.hash
  <filename>.stat
  graph.dot
  job.log
  run.toml
```

`run.toml` stores call-level timestamps, `duration_seconds`, exit code, and total non-`.rip` workdir size.
Timestamps are taken in the worker thread around the command attempts, so a call's duration never includes
coordinator work such as hashing another call's outputs.
`graph.dot` stores every output of the call plus the ancestor Nodes it consumed, in DAG registration order,
as [Graphviz DOT](https://graphviz.org/doc/info/lang.html) text: Node keys as ids, parent-to-child edges, and
each RuleCall's co-outputs in a dashed cluster. Render it with `dot -Tsvg graph.dot > graph.svg`.

## Execution report

`run() -> dict[str, RuleCallExecution]` is keyed by `call.relative_path.as_posix()`. One event represents one call and contains all output Node keys and paths.

Report includes:

- every active cache hit;
- every successful execution attempt;
- every failed or interrupted attempt.

Cached events have `cached=True` and no execution duration. Dependency-blocked calls have no event. `DAG.run()` stores a normally returned report as `dag.last_execution_report`.

With `keep_going=True`, independent branches continue. The final `ExecutionFailed` (an `ExceptionGroup` subclass in `necroflow.executor`) carries `execution_report`. `on_complete(report)` runs before that exception, allowing CLI result and summary materialization.

Without `keep_going`, the first failure stops new submissions. Calls already running finish and are recorded normally, so their work stays cached. `on_complete` is skipped and the first failure is re-raised.

## Dry run and explain

`dry_run=True` classifies currently available calls under the lock. It executes nothing, deletes nothing, and skips `on_complete`. Its only write is refreshing stored parent hashes it had to recompute, as a real run would.

Descendants of calls that would run remain unknown until real parent bytes exist (`state = null`, `will_run = null`, reason `parent_will_run`), unless their own outputs are missing or they are forced, incomplete or recipe-changed. Explain nests output Nodes under each RuleCall.

`explain` (CLI and MCP) takes no lock and may run beside a real run, so it never reads whole outputs and never writes. A consumer whose parent's stored hash is not trusted gets `state = "undecided"`, `will_run = null`, and reason `parent_hash_unchecked`; its descendants get `state = null` and reason `parent_undecided`. A real run or dry run settles them.

## Autoclean

Cleanup works on whole calls:

- requested calls and active final calls are protected;
- orphan cleanup removes whole inactive workdirs;
- after a consumer executes successfully or is reused from cache, an intermediate parent may be removed once all active consumers are up to date.

No individual sibling output cleanup exists.

On a later run, an intermediate removed by autoclean is rebuilt. If it comes
back byte-identical, its cached consumers survive, and the intermediate is
cleaned again after the consumers settle.

## CLI results

CLI result paths remain Node-level selections. After successful execution, only requested Nodes are copied from canonical workdirs into a new snapshot `results/<job>/<UTC time>/` (skipped when nothing changed). `manifest.toml` records visible path, canonical Node origin, and content hash.

`execution.toml` uses RuleCall report entries, so duration is never attached to an individual Node and co-output runtime is never double-counted.
The CLI `--reporter path.py:function` callback receives each job label and this
summary as a plain dict after the file is written.
Its top-level timings separate summed work from elapsed time:

- `cumulative_duration_seconds` sums the job's command durations; parallel calls add up.
- `command_wall_seconds` is the time at least one of the job's commands was running; overlaps count once.
- `[invocation]` holds whole-run figures, repeated in every job's file: `wall_seconds` from `dag.run()` start until
  results are copied, and `hash_seconds` spent hashing during planning, call completion, and result manifests.

These overlap and need not sum to `wall_seconds`; the rest is scheduling, metadata, and copying. Hashing runs one
file at a time on the coordinator, so summed hash time equals hashing wall time.

## Worked execution example

Consider five RuleCalls registered in this order:

```text
source
├── analyze → (data, log) ──→ report  [requested]
├── checksum                         [requested]
└── unused                           [not requested]

registration order: source, analyze, checksum, report, unused
```

The caller requests two output Nodes:

```python
dag.require([P.report, P.checksum])
dag.run()
```

### Planning

The planner follows owning RuleCalls and their parents from the requested Nodes:

```text
active:   source, analyze, checksum, report
inactive: unused
```

If `unused` has an existing workdir, it enters `plan.orphans`; otherwise it is
ignored. `analyze` remains a single call containing both `data` and `log`, even
though only `data` feeds `report`.

Assume every active output is initially missing. Classification begins as:

```text
source    → MISSING
analyze   → unknown; parent will run
checksum  → unknown; parent will run
report    → unknown; parent will run
```

Classification is lazy: consumers wait for final parent bytes before deciding
whether their cached result remains valid.

### First scheduler pass

The executor promotes `source` from `MISSING` to `READY`. The scheduler receives:

```python
ready = [source]
remaining = [source, analyze, checksum, report]
```

FIFO returns `[source]`. The executor checks resources, deletes
`source/.rip/dependencies.toml`, and submits
`rule_call_runner(source, log_path)`.

After runner success, the executor validates every declared output, writes the
ancestor graph and `run.toml`, stores output hashes, writes
`dependencies.toml` (with invalidator tokens) last, and records one `RuleCallExecution`.

### Newly available children

Once `source` is `DONE`, its children become classifiable:

```text
analyze   → MISSING → READY
checksum  → MISSING → READY
report    → unknown; analyze must settle
```

The next FIFO input is:

```python
ready = [analyze, checksum]
```

The executor may submit both concurrently when resources permit. A custom
scheduler may reverse them, but cannot select `report` before it is ready.

`analyze` executes once and must produce both `data` and `log`. Both outputs are
validated and hashed together. Its metadata records the exact source bytes it
consumed:

```toml
[[parents]]
node_key = "source/<provenance_hash>/raw.txt"
consumed_hash = "blake3:<64 lowercase hexadecimal characters>"
```

There is one call-level duration and one `RuleCallExecution`, containing both
output Node keys.

After `analyze` settles, `report` becomes classifiable. Its output is missing,
so it moves through `READY → RUNNING → DONE`.

For CLI runs, only `report` and `checksum` are copied into `results/`.
`analyze.data` and `analyze.log` remain together in the node store by default.
With `autoclean=True`, the intermediate `analyze` workdir may be removed after
`report` succeeds, and an existing `unused` orphan workdir is removed.

### Fully cached second run

When all required workdirs were retained, the next run classifies parent-first:

```text
source   → UP_TO_DATE
analyze  → source current SHA == consumed SHA → UP_TO_DATE
checksum → source current SHA == consumed SHA → UP_TO_DATE
report   → data current SHA == consumed SHA   → UP_TO_DATE
```

No runner is called. The report contains four cached `RuleCallExecution`
entries without new durations. Current hashes use the stored hash while the output's
stat signature is unchanged; a changed output is rehashed. Hashes are memoized for the
invocation.

### Rebuilt parent

If `source` is forced stale, its descendants wait for its new bytes:

```text
source   → rerun (forced)
analyze  → open (parent will run)
checksum → open (parent will run)
report   → open (parent will run)
```

Identical rebuilt source bytes preserve the `analyze` and `checksum` caches,
and `report` remains cached too. If source
bytes change, `analyze` and `checksum` become stale; `report` then reruns only
when the resulting `data` bytes disagree with its consumed hash or its other
cache checks require replay.

If `analyze` fails, `report` becomes `BLOCKED` without submission and receives
no execution event. With `keep_going=True`, independent `checksum` may still
finish; otherwise the first failure stops new submissions, and calls already
running finish and are recorded.

[Previous: Generated Config Files](generated-config-files.md) | [README](../README.md) | [Next: Scheduler Protocol](schedulers.md)
