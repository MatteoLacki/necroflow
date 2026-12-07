# What Happens When a Command Is Called in a Workflow

[Previous: Rules and Typed Outputs](rules.md) | [README](../README.md) | [Next: Generated Config Files](generated-config-files.md)

A workflow compiles one configured view of a shared DAG. Command calls calculate
identity and paths, and reuse identical computations, immediately. Building
command text and writing files to disk wait until execution.

## Flow at a glance

1. A root `Pipeline` and all of its prefixed subpipeline views compile into one
   shared `DAG`.
2. Each rule call validates its inputs, computes its provenance hash and final paths,
   and is immediately registered in that DAG, or swapped for an identical call
   already there.
3. Assigning the returned Nodes records request/result labels. A subpipeline adds
   its prefix to those labels only; it does not change computation identity.
4. For each root Pipeline, `P.finish()` closes construction and the caller adds
   that Pipeline's selected outputs to the shared DAG, commonly with
   `dag.require(P.sinks())`. Requirements from all configured Pipelines
   accumulate.
5. After every Pipeline has contributed its requirements, execution checks
   which calls in the combined required subgraphs are up to date. Only missing or
   stale calls get their commands built and their outputs written; up-to-date
   calls stay cached.

The running example compiles two root Pipelines into one DAG. The first is a
cohort with shared reference data, one subpipeline per sample, and a nested
quality-control subpipeline. The second is the simple sorting Pipeline:

```python
from necroflow import DAG, Pipeline, symlink, workflow

@workflow
def qc_pipeline(Q: Pipeline, bam) -> None:
    Q.metrics = collect_metrics(bam)
    Q.report = render_qc(Q.metrics)


@workflow
def sample_pipeline(S: Pipeline, reference, annotation, sample: dict) -> None:
    S.fastq = symlink(Fastq, sample["reads"])
    S.bam, S.align_log = align(S.fastq, reference)
    qc_pipeline(S.subpipeline("qc"), S.bam)
    S.counts = count_reads(S.bam, annotation)


@workflow
def cohort_pipeline(P: Pipeline, config: dict) -> None:
    P.reference = prepare_reference(path=config["reference"])
    P.annotation = prepare_annotation(path=config["annotation"])

    for sample in config["samples"]:
        sample_pipeline(
            P.subpipeline(f"samples/{sample['name']}"),
            P.reference,
            P.annotation,
            sample,
        )


@workflow
def sorting_pipeline(P: Pipeline, config: dict) -> None:
    P.source = source_text(path=config["input"])
    P.sorted = sort_text(P.source, reverse=config.get("reverse", False))


dag = DAG("nodes")

# One root Pipeline compiles the cohort.
P = Pipeline(dag)
cohort_pipeline(P, cohort_config)
P.finish()
dag.require(P.sinks())

# Another root Pipeline compiles an independent request namespace into the
# same shared DAG.
T = Pipeline(dag)
sorting_pipeline(T, sorting_config)
T.finish()
dag.require(T.sinks())

# Requirements from both Pipelines execute together.
dag.run()
```

For sample `A`, this creates labels such as `samples/A/bam`,
`samples/A/counts`, and `samples/A/qc/report`. The walkthrough below focuses on
that sample's multi-output `align(...)` call. `P` denotes the root Pipeline,
`S` its `samples/A` view, and `Q` the nested `samples/A/qc` view. `T` is
the independent sorting Pipeline. Both roots share `dag`, so their requirements
accumulate and identical rule calls would still be merged into one.

## 1. The Pipeline identifies the shared DAG

The CLI creates one DAG for the node store, then one Pipeline per expanded job
configuration:

```python
dag = DAG(nodes_dir)
P = Pipeline(
    dag,
    shellpath=selected_shell,
)
build_workflow(P, config)
P.finish()
```

Before compiling each configuration, the CLI checks that its job name has not
already appeared in this invocation. Duplicate names from different job files or
grid combinations fail before execution, with both source paths and configuration
numbers in the error.

The DAG owns the one shared copy of each rule call, output Nodes, required outputs, and
execution. One root Pipeline owns the finished state and qualified labels for
one workflow evaluation. `P.subpipeline(prefix)` creates a lightweight view over
that same state; the view shares the DAG, shell policy, nodes, and labels while
qualifying its attribute/item assignments. Every root Pipeline participating
in the same run references the same DAG.

## 2. The workflow supplies the compiling Pipeline

`@workflow` validates its first positional argument as an open `Pipeline`, sets a
private `ContextVar`, and runs the original function. It restores the previous
context in `finally`, including after exceptions. A decorated subworkflow receiving
`P.subpipeline(prefix)` temporarily activates that view. Ordinary helpers inherit
the caller's context. No source analysis or local-variable capture is involved.

Inside `sample_pipeline`:

```python
S.bam, S.align_log = align(S.fastq, reference)
```

`Command.__call__` resolves the active owner and logical arguments as:

```python
pipeline = S  # retrieved from the active workflow context
args = (S.fastq, reference)
kwargs = {}
```

Explicit `align(S, S.fastq, reference)` remains valid inside or outside a workflow.
A leading Pipeline takes precedence for that call without changing the context.
With neither an explicit owner nor an active context, the rule raises a
`RuntimeError` explaining that it requires `@workflow` or an explicit Pipeline.

A missing or incorrectly typed first workflow argument raises `TypeError` naming
the workflow and requiring an open Pipeline. A finished owner raises `RuntimeError`
with the same requirement. A workflow must be
an ordinary function: `async def` and generators (`yield`) are rejected with
`TypeError`, because their bodies would run later, outside the active Pipeline.

```python
@nf.workflow
def build(P, config):
    for path in config["paths"]:
        yield nf.symlink(Fastq, path)     # TypeError at decoration
```

Every rule call checks that its selected Pipeline remains open before hashing
or registering it. A view uses its root's construction state, DAG, and shell policy.
Every Node input must belong to `S.dag`. Nodes from another Pipeline sharing that
DAG are accepted; Nodes from a different DAG are rejected. Reusable subworkflows
therefore receive external Nodes such as `reference` explicitly.

## 3. Parent Nodes already know where their files will live

A Node gets its provenance hash and path the moment the rule call that makes it returns:

```python
S.fastq = symlink(Fastq, sample["reads"])   # the call runs here

S.fastq.provenance_hash  # 64 hex characters, already set
S.fastq.path             # nodes/symlink_Fastq/<provenance_hash>/reads.fastq.gz
S.fastq.path.exists()    # False: nothing has been written yet
```

So when `align(S.fastq, reference)` runs, both inputs already have their paths.
Knowing where a file will live and having written it are separate facts.
`sample["reads"]` is just a configuration value on the `symlink_Fastq` call.

## 4. Inputs and configuration are validated

Calling a rule inside a workflow does not run its shell command. It runs
`Command.__call__`, ordinary Python that checks the arguments, works out the
hashes and paths, and registers the call. The shell command runs later, in
`dag.run()`. One part does run now: the body of an `@command` function (the
lines with `outputs(...)` and `shell(...)`), once per call, because it decides
the outputs and the command text.

The rule validates Node inputs (positional or by name) against declared
Node subclasses and config values against their declared Python types. If an input can be
either a Node or a plain value (a mixed union such as `Fastq | str`), the call
checks what you passed. A Node is treated as a parent, and anything else must
match one of the plain-value types. Decorated command rules derive scalar/config and mixed
value defaults from their Python signature. Command construction rejects unknown or
wrongly typed defaults, defaults on pure fixed or variadic Node inputs, managed
Node defaults, and non-trailing positional defaults.
Every decorated-rule parameter must have a type annotation; an unannotated
parameter fails while the decorator constructs the Command, even when no command
placeholder references it. Return annotations remain optional and do not
declare outputs.

For example, given this declaration:

```python
@command
def align(fastq: Fastq, reference: Reference, min_quality: int = 20):
    bam, align_log = outputs(Bam, AlignLog)
    shell("aligner -q {min_quality} {fastq} {reference} -o {bam} -l {align_log}")
    return bam, align_log
```

these calls behave as follows:

```python
align(S.fastq, reference)                    # fine: min_quality defaults to 20
align(fastq=S.fastq, reference=reference)    # fine: same call, inputs by name
align(S.fastq, reference, min_quality=30)    # fine: config is passed by keyword

align(S.counts, reference)                   # TypeError: S.counts is not a Fastq
align(S.fastq, reference, min_quality="hi")  # TypeError: min_quality expects int
align(S.fastq, reference, quality=30)        # TypeError: no input called quality
```

Each failure happens before any hashing, so no call is registered.

At call time, necroflow matches your arguments to the declared inputs the way
Python matches arguments to a function signature (`Command.__call__` builds one
`inspect.Signature` per command and calls `bind()` on it). Node inputs can be
given by position or by name. Config values are given by name only. Python's own
rules catch missing, duplicate, and unexpected arguments and fill in defaults.

The values are then put into the command's declaration order, not the order you
wrote them, so call style never changes the hash:

```python
a = align(S.fastq, reference, min_quality=30)
b = align(reference=reference, min_quality=30, fastq=S.fastq)

assert a == b   # same hashes, so the very same Nodes
```

Your own `args` and `kwargs` are never modified.

`Command.__call__` coordinates the phases through focused methods:

```python
pipeline, args = self._target_pipeline(args)  # explicit or active Pipeline
pipeline._assert_open()
bound = self._bind_call(args, kwargs)
node_args, config = self._validated_inputs(pipeline, bound)
resource_requests = self._resource_requests(pipeline, bound)
nodes = self._compile_outputs(pipeline, node_args, config, resource_requests)
if isinstance(self.command, Executable):
    nodes = self._construct(pipeline, nodes[0].rule_call, bound, resource_requests)
return self._shape_outputs(nodes)
```

`_validated_inputs` also snapshots caller-owned list inputs and runs the Node and
config validation. `_compile_outputs` registers the call immediately for built-in recipes;
for executable declarations it creates an unregistered call, and `_construct`
runs the body and registers the call after the template is validated.

The validated values retain their named logical shape. Config contains every
effective config default as a concrete value. A fixed pure Node input stores one
Node, while a variadic input stores one ordered tuple of Nodes. A mixed input is
partitioned by its runtime branch: Nodes enter `node_inputs`; plain values enter
`input_values` under the same declared name:

```python
node_inputs, input_values = {}, {}
for (name, contract), value in zip(self._pos_inputs, node_args):
    if contract.variadic or isinstance(value, Node):
        node_inputs[name] = tuple(value) if contract.variadic else value
    else:
        input_values[name] = value
```

`RuleCall.parents` flattens those values only for graph traversal, preserving
declaration order and each tuple’s element order. Mixed plain values never enter
`parents` and therefore create no DAG edge. Command resolution reunites both
mappings in declaration order: Nodes become paths, while plain values remain
unchanged in the template's input mapping.

## 5. A candidate RuleCall receives its provenance hash

One candidate `RuleCall` represents the invocation and all of its co-outputs:

```python
call = RuleCall(
    dag=S.dag,
    rule=align,
    inputs=NamedValues({"fastq": S.fastq, "reference": reference}),
    input_values=NamedValues(),
    config={"min_quality": 20},
    command=align.command,
    shellpath=S.shellpath,
)
```

`RuleCall.__post_init__` computes the provenance hash and the relative path
immediately, before the constructor call above returns; there is no separate
compilation step and no window where they are unset. The hash covers what the
call is asked to do, never how the rule does it:

- The **rule name and location**: the rule's name and where it is defined. A
  decorated rule is located by its function's `module.qualname`, for example
  `workflow.align`. A workflow run as a script (`__main__`) uses the module name
  its file implies, so `python workflow.py` and `necroflow job.toml` share
  folders. Built-in rules are located by their output Node type, for example
  `necroflow.symlink_file:workflow.Fastq`.
- Every **argument by position**: positional inputs in declaration order, then
  keyword inputs, with defaults already filled in. Parameter names are left out.
- Each **parent** by its `provenance_hash` and the position of the output it
  supplies. A variadic input is one argument holding its parents in order, so
  group boundaries and order count.

In pictures, for the `align` call:

```text
  rule name and location ("align", "workflow.align") ───────┐
  argument 1: parent S.fastq   (provenance_hash, output 0) ─┤
  argument 2: parent reference (provenance_hash, output 0) ─┼─► SHA-256 ─► provenance_hash
  argument 3: 20 (min_quality, default filled in) ──────────┘
                                                                                  │
                                                                                  ▼
                                                              nodes/align/<provenance_hash>/aligned.bam

  Not hashed: the body or template, input and output types, parameter names,
  shell path, container policy, labels and prefixes, resource requests, `repeat`.
```

Because defaults are filled in, omitting a default and passing the same value
explicitly give one provenance hash. Changing a default moves the calls that
omit it to a new folder; the old folder stays on disk until you remove it
(see [Cleaning the node store](cli.md#cleaning-the-node-store)). Calls that pass
the value explicitly keep their folder.

Renaming a rule or moving it to another module changes its location, so its
calls get new folders too. Two branches of a project that share one `nodes/`
directory and define the same rule differently write to the same folders and
can overwrite each other's results; give each branch its own node store when
that matters.

How the rule runs is its **recipe**, compared at run time instead of hashed: the
unfilled template (or a built-in's recipe identity), the parameter names in
order, the shell path, and the container policy of container-capable rules
(`Command.container_capable`: a `{name}:` template prefix naming a `Docker`
input, or an executable declaration with a `Docker` input). Section 13 covers
how a changed recipe reruns a call in its existing folder. The parameter names
catch a reordered signature: swapping two parameters keeps every argument in
its position, and so the provenance hash, while each placeholder now receives
the other value.

A mixed input (`Fastq | str`) contributes a parent when it receives a Node and a
value when it receives a plain value; the two are encoded differently and never
collide. `Docker` values are ordinary arguments. Persisted dependency metadata
records mixed plain values as named diagnostic type/value representations;
those representations are not the identity encoding.

The hash is exactly 64 lowercase hexadecimal characters, and its domain names
the identity format (`IDENTITY_FORMAT`). The policy is
framework-owned; there is no custom hashing hook.

## 6. Relative and absolute paths are derived

`__post_init__` derives the rule-call identity and its provenance folder (`call.workdir`) right after
the hashes above:

```python
call.relative_path = Path(rule.__name__) / provenance_hash
call.workdir = S.dag.nodes_dir / call.relative_path
```

Each output receives its declared `Node.filename`. Command construction has
already rejected output Node subclasses whose `filename` is `None`; filename-less
Node subclasses remain valid as input contracts, but there is no output-name fallback:

```python
node.relative_path = call.relative_path / output_filename
node.path = S.dag.nodes_dir / node.relative_path
```

Each artifact is an instance of its declared `Node` subclass and stores
`output_name`, `relative_path`, `path`, `rule_call`, and `info`.
Its class supplies `filename` and `invalidator`. `config`, `rule`, `command`, `parents`, and `output_nodes` are not
copied onto the Node — they are properties that read through `node.rule_call`.
One `RuleCall` per invocation stays the single place those values live.

For a multi-output call:

```text
align/<64-hex-provenance-hash>/aligned.bam
align/<64-hex-provenance-hash>/align.log
```

Command names and output filenames must each be one safe relative path component.
The actual filesystem's component and total path limits are checked before the
rule returns.

Co-outputs must resolve to distinct paths within their shared provenance folder.
Duplicate paths raise `ValueError` during the rule call, before the call is registered or
any file is touched. The error identifies the rule, both output names and
Node subclasses, and the conflicting filename. Change one output's `Node.filename`
to fix it; if both outputs use the same type, declare a separate subclass with a
different filename. Renaming an output variable alone does not change its path.
Right: each output type has its own filename, so the paths differ.

```python
class Bam(Node):
    filename = "aligned.bam"

class Log(Node):
    filename = "align.log"

@command
def align(reads: Fastq):
    bam, log = outputs(Bam, Log)    # align/<hash>/aligned.bam and align/<hash>/align.log
    ...
```

Wrong: both outputs use the same type, so both land on `aligned.bam`. This
raises `ValueError` at the call, and renaming the variables does not help.

```python
@command
def align(reads: Fastq):
    bam, bam_copy = outputs(Bam, Bam)    # both: align/<hash>/aligned.bam
    ...
```

Fix: give the second output its own subclass and filename.

```python
class BamBackup(Bam):
    filename = "backup.bam"

@command
def align(reads: Fastq):
    bam, bam_copy = outputs(Bam, BamBackup)    # aligned.bam and backup.bam
    ...
```

A rule always has the same set of outputs. It cannot make a variable number of
them, because every output needs its path before the command runs. To get one
result per chromosome, call the rule once per chromosome. Each call is cached on
its own:

```python
for chrom in ["chr1", "chr2", "chrX"]:
    P[f"bams/{chrom}"] = align_chromosome(reads, chrom=chrom)
```

If you would rather have one Node, declare a directory output and let the
command write as many files into it as it needs.

Inputs retain their parent calls' paths, so matching basenames across distinct
workdirs are valid; inputs are not automatically copied into the consumer's workdir.

## 7. The DAG registers the RuleCall, or reuses an identical one

The DAG is a dictionary that holds one RuleCall per provenance folder:

```python
dag.calls: dict[Path, RuleCall]
```

The lookup key is `call.relative_path`, which contains the rule name and full
provenance hash.

If no call exists, the DAG registers the candidate and all of its outputs.
If the key already exists, the DAG returns the existing RuleCall and its
existing Node objects. Two calls at one path come from rules with the same
name and location; if they declare different outputs or run different
recipes, registering raises `ValueError` naming the rule, so one of them must
be renamed. Registering also raises `ValueError`
when an identical call carries different resource requests (for rules with
resource defaults) or when an output path is already registered.

Consequently, identical calls through differently prefixed views—or through
different root Pipelines sharing a DAG—return identical objects during workflow
evaluation:

```python
first = P.subpipeline("aliases/first")
second = P.subpipeline("aliases/second")
first.fastq = symlink(Fastq, "shared.fastq.gz", pipeline=first)
second.fastq = symlink(Fastq, "shared.fastq.gz", pipeline=second)

assert first.fastq is second.fastq
```

The provenance hash is computed for each candidate and supplies the lookup
key. The two labels differ, but prefixes never enter the hash.
Executable bodies run during construction, before the call is registered, including on cache hits.
The shell command runs only when execution is required.

## 8. The rule returns the shared Node values

A single-output rule returns one Node. A multi-output rule returns its declared
named-tuple shape. Co-outputs share the one RuleCall, the provenance hash,
workdir, command text, and execution.

At return time:

```python
node.rule_call
node.provenance_hash
node.relative_path
node.path
```

are final.

Nodes support `set(nodes)` and dictionary keys. Equality and Python hashing use
`node.relative_path`: rule name, provenance hash, and output filename. Identical
outputs compare equal across DAGs and node-store roots; co-outputs remain distinct
despite sharing a provenance hash. Labels, descriptions, and runtime state do not
affect equality or hashing. Address fields must not be reassigned after creation.

## 9. Assignment creates Pipeline-local labels

Attribute and item assignment share one namespace:

```python
P = Pipeline(dag)                # the root Pipeline
S = P.subpipeline("samples/A")   # a view of P that adds the prefix "samples/A/"
node = symlink(Bam, "sample_A.bam", pipeline=S)

S.bam = node                     # records the label "samples/A/bam" in P
assert S.bam is S["bam"]
assert S.bam is P["samples/A/bam"]
```

Assignment records a qualified label in the root Pipeline. Labels are not
stored on the shared Node because one Node can have different labels in
different Pipelines.

Several labels in one Pipeline may alias the same Node:

```python
P["featured_qc"] = P["samples/A/qc/report"]
P["exports/qc"] = P["samples/A/qc/report"]

assert P["featured_qc"] is P["exports/qc"]
assert P.labels_for(P["featured_qc"]) == (
    "samples/A/qc/report",
    "featured_qc",
    "exports/qc",
)
```

The Pipeline's `nodes` list contains that Node once. Labels cannot be
overwritten and must refer to Nodes in the same DAG. Item labels may be
relative POSIX paths:

```python
cohort_summary = combine_counts(P, sample_counts)
P["exports/cohort"] = cohort_summary
assert P["exports/cohort"] is cohort_summary
```

Each component must be non-empty, non-dot-prefixed, and neither `.` nor `..`;
absolute paths and repeated or trailing separators are rejected. Encoded
components are limited to Linux `NAME_MAX` (255 bytes), and the relative label
plus output filename to Linux `PATH_MAX` (4096 bytes). Assignment also rejects
result paths where one output would have to be both a file and a directory.
These checks happen at assignment; labels remain outside both Node hashes.

Subpipeline views apply the same operation after qualifying the local name:

```python
S = P.subpipeline("samples/A")
Q = S.subpipeline("qc")
Q.report = render_qc(Q, Q.metrics)

assert Q.report is S["qc/report"]
assert Q.report is P["samples/A/qc/report"]
assert Q.labels == P.labels
assert Q.nodes == P.nodes
```

Nested subpipelines compose their relative POSIX prefixes. Prefixes
are request/result presentation only and never affect rule or provenance
hashes, so identical calls through different views still end up as one Node.
External input Nodes are passed explicitly to reusable subworkflows.

## 10. Finishing freezes construction and enables request selection

The workflow mutates its Pipeline and returns `None`. The CLI then calls
`P.finish()`, which freezes the root and every subpipeline view. Later rule
calls, label assignments, and subpipeline creation raise `RuntimeError`.
`finish()` is idempotent on the root; calling it through a view is rejected so
a nested workflow cannot freeze its caller unexpectedly. The DAG remains open,
allowing other root Pipelines to compile into the same shared registry.

After finishing, the caller resolves explicit labels or uses the Pipeline's
sinks and marks those outputs required:

```python
build_workflow(P, config)
P.finish()
dag.require(P.sinks())
```

Requirements from multiple Pipelines accumulate. Registration and requirement
selection are separate: registering happens during rule calls; `require()`
controls which subgraphs execute.

## 11. Execution handoff

`P.finish()` freezes construction. Callers select labels or sinks, then record endpoint Nodes with `dag.require()`.
Requirements from all root Pipelines sharing the DAG accumulate.

Planning begins inside `dag.run()` under the node-store lock.
It converts requested Nodes to owning RuleCalls, follows `parent_calls`, and preserves insertion order from `DAG.calls`.
Requesting one co-output activates the complete RuleCall; only later CLI result copying remains Node-selective.

A call is **active** if a requested output needs it: the call producing it and all
its ancestors. The rest are inactive. An inactive call that already has a folder on
disk is an **orphan**: it never runs, and `autoclean` may remove it (see
[Executor](executor.md#required-closure-and-orphans)).

`planning.plan_execution()` partitions active and orphan RuleCalls, then walks the active calls once in registration order, which is topological by construction.
A call that will be rebuilt leaves its active descendants open, with reason `parent_will_run`, until it finishes and its bytes can be checked. A descendant is decided at once only when a reason of its own already settles it: missing outputs, forced invalidation, an incomplete last run, or a changed recipe. Verdicts and reasons live in the returned `ExecutionPlan`, never on the RuleCall.

Once every parent call is up to date, each call gets one verdict. The checks run
in this order and stop at the first that applies:

```text
 outputs missing on disk? ─────────── yes ──► MISSING   (will run)
        │ no
        ▼
 any stale reason? ────────────────── yes ──► STALE     (will run)
   · forced_invalidation
   · no dependencies.toml: the last attempt never finished  (incomplete_run)
   · recipe differs from the recorded one  (recipe_changed)
   · invalidator token changed
   · dependency metadata missing or mismatched
   · a parent's consumed_hash is missing, or from another hasher
   · a parent's bytes differ from its consumed_hash (parent_content_changed)
        │ no
        ▼
 a parent hash could not be checked cheaply? ── yes ──► UNDECIDED (explain and dry runs only)
        │ no
        ▼
      UP_TO_DATE   (will not run)
```

When the verdict is decided depends on the parents:

```text
 all parent calls UP_TO_DATE   ──► run the checks above now, while planning
 some parent call will run:
     own outputs missing,      ──► MISSING or STALE at once
     forced, incomplete
     or recipe changed
     otherwise                 ──► left open until the parent finishes, then run the
                                   checks against the parent's new bytes
```

## 12. Commands remain lazy

A rule call fixes where its outputs will live, but runs nothing:

```python
S.bam, S.align_log = align(S.fastq, reference)

S.bam.path            # nodes/align/<hash>/aligned.bam: already known
S.bam.path.exists()   # False: nothing has run
# No command text yet. It is built on the first attempt, then cached on the call.

dag.run()
S.bam.path.exists()   # True
```

The executor's `Execution` object owns each active call's run `Phase`. A call whose parents are all done is settled: an up-to-date verdict makes it done at once, a missing or stale one makes it ready. Default FIFO ordering follows the order RuleCalls were registered. Custom schedulers receive ready calls, remaining (waiting or ready) calls, and available resource capacity. Executor retains dependency gates, resource admission, submission, retries, and state transitions.

For example, after a first complete run, suppose sample `A` now calls `align` with
`min_quality=30` instead of the default. That changes `align`'s provenance hash,
and therefore the hashes of everything downstream, so those calls are MISSING.
Their parents are still cached:

```text
call                 start      then
prepare_reference    DONE       (cached, never submitted)
prepare_annotation   DONE       (cached, never submitted)
symlink_Fastq        DONE       (cached, never submitted)
align                READY      → RUNNING → DONE
collect_metrics      WAITING    → READY → RUNNING → DONE
render_qc            WAITING    → READY → RUNNING → DONE
count_reads          WAITING    → READY → RUNNING → DONE
```

One submission runs one complete RuleCall. Before each attempt, `RuleCall.validate_dependencies()` checks provenance serialization, including nullable config encoding, before the executor clears the call's declared outputs (`RuleCall.clear_outputs()`), so a replay into an existing provenance folder never finds a prior output already there; other files under `{workdir}` are left alone. The default runner is `runners.run_call(call, log_path)`; callable command text is built during provenance validation and cached on the call. Building it also strips a leading `{name}:` Docker prefix; `RuleCall.container` then returns the selected `Docker` value and `run_call` launches it with `docker run`. `runners.attempt` wraps the runner with retries and timestamps and returns an `Outcome`. The runner must produce every declared output.

## 13. Writing results commits the cache state

After provisional success, executor validates all co-outputs and writes dependency metadata (including the call's recipe), output hashes, invalidator tokens, ancestor graph, report, run stats, and finally call-level state. Each parent metadata entry stores the tagged content hash consumed by this call.

Before running anything, the plan compares each call's recipe with the one recorded there. A different recipe makes the call STALE with reason `recipe_changed`; it reruns in its existing provenance folder after its old outputs are deleted, and the log notes that the structure of the call changed.

Children become eligible only after all parents settle successfully. A rebuilt parent does not force its descendants to rerun: deferred child checks preserve valid caches for identical rebuilt bytes. Autoclean considers parents for deletion after either execution or a cache hit, once all their consumers are done. A failed call blocks its descendants, which are never submitted.

CLI result copying selects requested outputs whose owning calls are marked
`up_to_date` in this invocation's report, including cache hits. During a
keep-going run, partial outputs from failed or interrupted calls and old outputs
from blocked calls are excluded from results and their manifest. Previously
managed copies of those excluded outputs are removed. Execution summaries still
include the failure events.

Identity, paths, registering, and RuleCall order happen right away. Cache checks, building command text, writing outputs, and copying results happen after construction.

## Executable shell construction

Declarations support `import necroflow as nf`, including `@nf.command`,
`nf.outputs(...)`, and module-qualified artifact types. Static lookup resolves
names and module attributes without evaluating calls or object properties.

Bare `@command` analyses a fixed prefix of `outputs(...)` assignments and the
input/config/resource signature. Its original function executes once per user
call during graph construction. `construction.py` provides a ContextVar-backed
Construction and public shell. The decorator does not rewrite or recompile your
function: the body you wrote is the body that runs.

```python
@nf.command
def align(fastq: Fastq, reference: Reference, min_quality: int = 20):
    bam, align_log = nf.outputs(Bam, AlignLog)  # returns this call's precreated Nodes
    print(bam.path)                             # plain Python: runs on every align(...) call
    nf.shell("aligner -q {min_quality} {fastq} {reference} -o {bam} -l {align_log}")
    return bam, align_log
```

Calling `align(S.fastq, reference)` does this:

```text
Construction(recipe, call) is placed in a ContextVar
your function runs as written
  nf.outputs(Bam, AlignLog)  reads the ContextVar and returns call.output_nodes
  nf.shell("...")            reads the ContextVar and stores the template
the return value is checked: exactly the declared Nodes, in order
the ContextVar is reset in finally
```

Since `outputs()` and `shell()` are ordinary functions that look up the active
construction, calling them outside a body fails:

```python
nf.shell("echo hi")
# RuntimeError: outputs() and shell() require an active @command construction
```

Before the body runs, the call's arguments are bound and validated and its
resource requests are resolved. Identity and output paths come next. They depend
only on the declared outputs and the inputs, so an unregistered RuleCall and its
output Nodes exist before your code starts. That is why `outputs()` can return
Nodes that already have paths. `shell()` must be called exactly once, with a
non-empty template. After the body returns, the template's Docker prefix and
placeholders are checked, along with the returned Nodes. Only then is the call
registered in the DAG.

**Unlike Snakemake.** In a Snakemake `run:` block, each `shell()` call runs its
command there and then, at job time, so several calls run several commands in
turn. A necroflow body runs while the graph is being built, long before anything
executes. `shell()` runs nothing; it only records the command template. That one template
*is* the call's command: it is rendered once, its Docker prefix picks the
container, it runs as one submission with one log, and a retry reruns all of it.
A second `shell()` would leave necroflow guessing how to join the two, so it
raises `ValueError` instead.

To run several steps, put them in one template:

```python
nf.shell("samtools sort {bam} -o {sorted} && samtools index {sorted}")
```

Snakemake also runs shell commands in bash strict mode (`set -euo pipefail`).
Necroflow does not: on the host the template runs through `/bin/sh` unless
another shell is selected. In a multi-line template only the last command's exit
status counts, so chain steps with `&&` or start the template with `set -e`.

A body may not call another command; compose commands in a workflow instead.
Calling a command again with the same arguments runs the body again but returns
the same Nodes. If the body raises an exception, nothing is registered and no
files are created.

A command that calls another command inside its body is rejected:

```python
@nf.command
def sort_bam(bam: Bam):
    sorted_bam = nf.outputs(Sorted)
    nf.shell("samtools sort {bam} -o {sorted_bam}")
    return sorted_bam

@nf.command
def sort_and_index(bam: Bam):
    index = nf.outputs(Index)
    sorted_bam = sort_bam(bam)   # another command, called inside a body
    nf.shell("samtools index {sorted_bam} -o {index}")
    return index

sort_and_index(P.bam)
# RuntimeError: commands cannot be called inside command declarations;
# compose them in a workflow
```

Make each step its own command and connect them in the workflow:

```python
P.sorted = sort_bam(P.bam)
P.index = index_bam(P.sorted)
```

Repeating a call reruns the body, but the DAG hands back the Nodes it already
has:

```python
first = sort_bam(P.bam)    # body runs, call registered
second = sort_bam(P.bam)   # body runs again, same call found
assert first is second
```

A body that raises leaves the DAG as it was:

```python
@nf.command
def sort_bam(bam: Bam, level: int = 6):
    sorted_bam = nf.outputs(Sorted)
    if level > 9:
        raise ValueError(f"level must be 0-9, got {level}")
    nf.shell("samtools sort -l {level} {bam} -o {sorted_bam}")
    return sorted_bam

sort_bam(P.bam, level=99)
# ValueError: level must be 0-9, got 99
# No call is registered and the node store is untouched.
```

Every call needs an address, its provenance folder
`nodes/<rule>/<provenance_hash>/`, because the cache finds results by folder.
The address comes from the rule's name and location and the call's arguments
(section 5), never from the body's code. Code changes are caught separately:
each run compares the call's recipe (the unfilled template the body built, the
parameter names, the shell, and the container policy) with the recipe the last
successful run recorded in `.rip/dependencies.toml`. A different recipe reruns
the call in the same folder, and the log says the structure of the call
changed and lists what changed:

```text
start  sort_bam (level=6) → nodes/sort_bam/<provenance_hash>
       sort_bam: structure of the call changed
         template: 'samtools sort {bam} -o {sorted_bam}' → 'samtools sort -l {level} {bam} -o {sorted_bam}'
```

The comparison uses the template the body builds, not the body's source.
Comments, formatting, docstrings, and refactors that build the same template
cost nothing. Two consequences:

- Editing a body so that it builds a different template reruns that command's
  calls in place. Their children rerun only if the new outputs' bytes differ.
- Upgrading Python reruns nothing.

A value the body writes into the template itself, for example with an
f-string, is part of the recipe. Prefer placeholders such as `{threads}` for
resource values: an f-string thread count would make a changed resource request
look like a changed recipe and rerun the call.

Absolute paths under the node store are the exception. An f-string with
`{bam.path}` bakes in where `nodes/` lives, so the recipe records that prefix as
`<nodes>/`. Moving or renaming the node store therefore reruns nothing. The
command that actually runs keeps its real paths.

Ordinary config is hashed as usual, through the provenance hash. Resource
requests are not hashed at all. A body may therefore branch on a resource value,
for example to pass a thread count to the tool, but the branch must not change
what the outputs contain or which outputs exist: the cache cannot tell the
branches apart.

Resource values (`Resource[int]`, `Resource[float]`, `Resource[str]`) are
resolved before the body runs. Float requests and caps, and `memory_bytes`, are
supported. `@command` declarations reject `threads="all"`; give a concrete
integer instead. `"all"` only becomes a number when the run applies its thread
cap, and by then the body has already built the template and is not run again.

Templates render once with shell quoting. F-string doubled braces preserve
placeholders; literal shell braces must be doubled in the resulting template.
Artifact arguments stay typed; .path is available without implying file existence.
Inspection also executes bodies: prints go to the Python process, not subprocess
logs. Helper, global, and environment state matter only through the template the
body builds.

Built-in text/symlink rules keep private construction; their recipe is a versioned writer identity
(text files) or their shell template (symlinks).

Variadic shell placeholders preserve tuple order and duplicates. `{files}` emits
independently quoted paths, `{files:flag=-f}` repeats the flag for each path, and
`{files:sep=,}` joins raw paths before quoting one argument. The latter emits an
empty argument for an empty tuple; the other forms emit none. Tuple formats are
validated during construction; flag and separator options cannot be combined.

## Typed external-file shorthand

`symlink(Type, path)` compiles through the existing symlink-file rule factory.
It selects the active workflow Pipeline, or an explicit `pipeline=P`, and invokes
`symlink_<TypeName>` with one string config input `path` and one typed output
`file`. The output type locates the rule
(`necroflow.symlink_file:<module>.<Type>`); path text is an argument, so it
enters provenance. String and PathLike spellings with identical text give one
shared call. No global rule registry or label-derived identity is introduced.
Construction, owner validation, registering, resource policy, and execution follow
the normal Command lifecycle. The helper creates no files during construction;
the shell command creates the symlink during execution, retaining consumed-hash
tracking of external contents.

List artifact inputs use list[Node] contracts alongside tuple[Node, ...]. Validate
the declared container and element types; copy caller-owned lists before running
the body and snapshot their dependencies into plain tuples before hashing.
Executable bodies receive lists for list annotations. Parent grouping and shell expansion operate on immutable tuple snapshots. List contract type names
include their element types; existing tuple identity encodings are unchanged.

A VAR_POSITIONAL parameter annotated with a Node type (or Node-only union) is
analysed as one tuple dependency group; its original signature remains intact.
Binding collects *arguments into that tuple, and BoundArguments expands it again
when executing the declaration. Scalar/resource parameters after it are keyword-only.
Annotated per-element Node types may carry Many bounds for the whole group.
Non-Node varargs and VAR_KEYWORD declarations are rejected at decoration time.

## Typed text-file shorthand

`text_file(Type, text, *, encoding="utf-8", pipeline=None)` compiles through the
existing text-file rule factory. Like `symlink`, it selects the active workflow
Pipeline or explicit `pipeline=P`, then invokes `text_file_<TypeName>` with one
string config input `text` and one typed output `file`. The return type preserves
the supplied Node subclass, which must declare a filename.

The output type locates the rule (`necroflow.text_file:<module>.<Type>`); text
is an argument, so it enters provenance. The encoding is part of the writer's
recipe, so changing it rewrites the file in place. Identical calls share one Node across labels and workflow
views. Construction creates no files; the existing Python writer writes
text during execution. Owner validation, construction boundaries, resource policy,
and execution follow the normal Command lifecycle. No registry or label-derived
identity is introduced.

[Previous: Rules and Typed Outputs](rules.md) | [README](../README.md) | [Next: Generated Config Files](generated-config-files.md)
