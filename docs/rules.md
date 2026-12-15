# Rules and Typed Outputs

[Previous: Config Validation](config-validation.md) | [README](../README.md) | [Next: Command-Call Lifecycle](rule-call-lifecycle.md)

Use executable `@command` declarations with `outputs(...)` and `shell(...)` in
the body.

```python
from necroflow import Resource, command, outputs, shell


@command
def run_sage(
    spectra: SpectraFile, fasta: Fasta, config: SageConfig, threads: Resource[int] = 4
):
    results_json, results_pin = outputs(SageResultsJson, SageResultsPin)
    shell("sage {config} -f {fasta} -o {workdir} {spectra}")
    return results_json, results_pin
```

The body is not part of a call's identity. The provenance hash covers the rule's
name and location, its arguments and its parents; the registered template is
stored as the call's recipe and compared at run time (see [Caching](caching.md)).

The decorator form executes ordinary Python during graph construction.

For a decorated rule, the function signature is the complete input schema.
Every parameter must have a type annotation: Node dependencies use a
`Node` contract, scalar/config inputs use ordinary Python types, and a
fixed mixed union may select either kind at call time.
Necroflow rejects an unannotated parameter when the decorator constructs the
Command, even if the command does not reference that parameter. Calls likewise
reject keyword inputs absent from the declared schema before fingerprinting or
DAG interning. The function's return annotation is optional and ignored;
outputs are declared only with `outputs(ConcreteNode)`.

```python
@nf.command
def align(
    fastq: Fastq,  # Node dependency
    reference: Reference | str,  # mixed union: a Node or a plain value
    min_quality: int = 20,  # plain config value with a default
):
    bam = nf.outputs(Bam)
    nf.shell("aligner -q {min_quality} {fastq} {reference} > {bam}")
    return bam
```

Inside a workflow:

```python
P.a = align(P.fastq, P.fasta)  # reference is a parent Node
P.b = align(P.fastq, "hg38", min_quality=30)  # reference is just a string
```

Calls that do not fit the signature fail while the graph is being built:

```python
align(P.fastq, "hg38", minimum=3)
# TypeError: align: got an unexpected keyword argument 'minimum'

align("reads.fastq", "hg38")
# TypeError: align: 'fastq' expected Node, got 'str'

align(P.fastq, "hg38", min_quality="high")
# TypeError: align: 'min_quality' expected <class 'int'>, got 'str'
```

And a missing annotation fails earlier, at the decorator:

```python
@nf.command
def broken(fastq: Fastq, level): ...


# TypeError: rule 'broken': inputs missing type annotations: ['level']
```

## Command input defaults

Scalar/config inputs on decorated command rules may use ordinary Python
defaults. Pure Node inputs remain explicit dependencies and must not have
defaults; mixed Node/value inputs may default to one of their value arms:

```python
@command
def run_sage(
    spectra: SpectraFile,
    train_fdr: float = 0.05,
    test_fdr: float = 0.01,
    plugin: str | None = None,
):
    results = outputs(SageResults)
    shell("sage --train-fdr {train_fdr} --test-fdr {test_fdr} {spectra} -o {results}")
    return results


P.results = run_sage(P, P.spectra)
```

Defaults are validated when the Command is declared. A config default must satisfy
its runtime-checkable annotation. A mixed-input default must satisfy one of its
non-Node arms; a managed Node cannot be captured as a default because it belongs
to one concrete DAG. Defaults on pure fixed or variadic Node inputs raise
``TypeError``. Positional mixed defaults must be trailing among positional
inputs so omission cannot shift a later required dependency. ``text_file(Type, text)`` requires its text input explicitly;
``symlink(Type, path)`` requires an external path.

Defaults are expanded before a rule call is validated and fingerprinted. An
omitted value and the same value passed explicitly therefore intern to the same
Node. Overriding or changing an effective default changes the fingerprint just
like changing any other config input.

## Mixed Node/value inputs

A fixed union may combine one or more `Node` contracts with ordinary Python
types. It remains one positional logical input:

```python
@command
def consume(source: Bam | str | None = None):
    result = outputs(Result)
    shell("touch {result}" if source is None else "tool {source} > {result}")
    return result


P.managed = consume(P, P.bam)  # P.bam is a parent dependency
P.external = consume(P, "/data/external.bam")  # no parent dependency
P.absent = consume(P)  # same call identity as consume(P, None)
```

At call time, a managed `Node` is checked against the Node arms and must
belong to the compiling Pipeline's DAG. Any other value is checked against the
non-Node arms. A matching Node creates a DAG edge and contributes parent lineage
to provenance. A matching plain value creates no edge and contributes its named,
canonical value and positional input order directly to provenance. Consequently,
an external filename passed as `str` is fingerprinted by that string; necroflow
does not track or hash the external file's contents.

Mixed inputs may be passed positionally or by keyword, whichever value arm is
selected: `consume(P, value)` and `consume(P, source=value)` intern to the same
call. The body receives typed Nodes or unchanged plain values. Templates render
Nodes as paths and shell-quote substitutions. `None` renders as literal `None`;
branch in the body when absence should omit an argument.

Mixed element unions inside variadic tuples, such as
`tuple[Bam | str, ...]`, remain invalid. Variadic inputs model only ordered Node
dependency groups.

## Variadic Node inputs

Use `list[Node]` or `tuple[Node, ...]` for an ordered number of artifact inputs.
A list annotation requires a list; a tuple annotation requires a tuple. Order and
duplicates are preserved. Sets and generators are not supported as named dependency collections.
Expanded positional artifact inputs are available through the star-argument form below. The collection kind and element contract participate in recipe identity.

```python
@command
def merge(bams: list[Bam]) -> MergedBam:
    merged = outputs(MergedBam)
    shell("samtools merge {merged} {bams}")
    return merged


P.merged = merge(P, sample_bams)
```

Alternatively, annotate each expanded argument with its artifact type:

```python
@command
def merge(*bams: Bam, threads: Resource[int] = 1) -> MergedBam:
    merged = outputs(MergedBam)
    shell("samtools merge -@ {threads} {merged} {bams}")
    return merged


P.merged = merge(P, bam0, bam1, threads=4)
P.other = merge(P, *sample_bams, threads=4)
```

Inside the body, `bams` is `tuple[Bam, ...]`, following ordinary Python rules.
Fixed inputs may precede it; later config/resource parameters are keyword-only.
An empty star group is allowed unless bounded with
`*bams: Annotated[Bam, Many(min=1)]` or rejected explicitly in the body.
Node unions are supported. Scalar/mixed varargs and `**kwargs` declarations are
rejected. Group ordering, duplicates, DAG validation, and all template formats
behave identically to a named tuple input. The original Python signature is
preserved for static checking and runtime binding.

Both plain forms accept zero or more artifacts. Use
`Annotated[list[Bam], Many(min=1, max=10)]` (or the tuple equivalent) for inclusive
bounds. `Many()` defaults to a minimum of one; `max=None` is unbounded. Element
unions such as `list[Bam | Cram]` work; mixed artifact/scalar element unions do not.
Every artifact must belong to the compiling Pipeline's DAG.

Lists are copied before construction. The body receives a fresh list matching its
annotation; dependencies are recorded as an immutable tuple before body execution.
Mutating the caller's list later cannot change a call's identity, dependencies, or
rendered arguments. The template's collection binding refers to that original
snapshot, even if the body modifies its private list. Build the intended dependency
list in the workflow before calling the command.

Several groups can coexist with fixed artifact inputs.
The normal template renderer expands `{bams}` to independently quoted paths;
`flag=` and `sep=` formats below apply equally to lists and tuples.
See `examples/simple_dag.py` for a cohort workflow that collects logs in a list.

## Declaring rule outputs

Bind every output to a real local name:

```python
import necroflow as nf


class Bam(nf.Node):
    filename = "aligned.bam"


class Log(nf.Node):
    filename = "align.log"


@nf.command
def align(reads: str):
    bam, log = nf.outputs(Bam, Log)
    nf.shell("aligner {reads} > {bam} 2> {log}")
    return bam, log
```

`@command` executes the body and requires a registered shell. After an optional
docstring it contains one or more top-level `name = outputs(ConcreteNode)`
assignments (or `a, b = outputs(A, B)` for multiple artifacts) and a final return of each declared name exactly once. The return order
defines the rule call's single-node or tuple shape. This is ordinary valid Python, so
linters understand that the names are bound and type checkers can preserve the return
shape through pipeline assignments.

## Multi-output rules

A rule with multiple declared outputs is a single RuleCall. Requesting either output activates, executes, validates, hashes, reports, retains, and cleans all co-outputs together; CLI results still copy only requested Nodes:

```python
@command(threads=4)
def align(fastq: Fastq, ref: str):
    """Align reads with BWA-MEM, capturing the log."""
    bam, log = outputs(Bam, Log)
    shell("bwa mem {ref} {fastq} > {bam} 2> {log}")
    return bam, log


dag = DAG("nodes")
P = Pipeline(dag)
P.fastq = symlink(Fastq, config.path, pipeline=P)
P.bam, P.log = align(P, P.fastq, ref="hg38")
P.finish()
dag.require(P.sinks())
```

## Types and subtypes

Node subclasses form an inheritance hierarchy — a rule accepting `Bam` also accepts `SortedBam`:

```python
class SortedBam(Bam):
    """Coordinate-sorted BAM."""

    filename = "sorted.bam"


@command
def sort(bam: Bam):
    """Sort BAM by coordinate with samtools."""
    sorted_bam = outputs(SortedBam)
    shell("samtools sort {bam} -o {sorted_bam}")
    return sorted_bam


@command
def quantify(bam: SortedBam, gene_model: str):  # only accepts sorted bam
    """Count reads per gene using featureCounts."""
    counts = outputs(Counts)
    shell("featureCounts -a {gene_model} {bam} -o {counts}")
    return counts
```

The same pattern is useful for format families. Define a base `Node` for the
format contract, then make every concrete output subclass it. Downstream rules
can accept the base class when they only care that the input is a valid member
of that family. A `Node` whose `filename` is `None` is input-only:
using it in `outputs(...)` raises `TypeError` when the Command is
declared. Every concrete output type must resolve to a non-`None` filename;
necroflow does not infer one from the output variable or mapping key.

This makes a filename-less base class an abstract format contract without
requiring a separate marker:

```python
class MmappetDataset(Node):
    """Base type for mmappet directory outputs."""


class PrecursorTable(MmappetDataset):
    filename = "precursors.mmappet"


class FilteredPrecursors(MmappetDataset):
    filename = "filtered.mmappet"


class IndexedDataset(Node):
    """Base type for outputs with a ready-to-query index."""


class IndexedFilteredPrecursors(FilteredPrecursors, IndexedDataset):
    filename = "indexed-filtered.mmappet"


@command
def filter_precursors(precursors: PrecursorTable):
    filtered_precursors = outputs(FilteredPrecursors)
    shell("filter-mmappet {precursors} > {filtered_precursors}")
    return filtered_precursors


@command
def index(dataset: FilteredPrecursors):
    indexed_filtered_precursors = outputs(IndexedFilteredPrecursors)
    shell("index-mmappet {dataset} > {indexed_filtered_precursors}")
    return indexed_filtered_precursors


@command
def score(dataset: MmappetDataset):
    scores = outputs(Scores)
    shell("score-mmappet {dataset} > {scores}")
    return scores


@command
def query(dataset: IndexedDataset):
    report = outputs(Report)
    shell("query-index {dataset} > {report}")
    return report


@command
def import_any_mmappet(dataset: PrecursorTable | FilteredPrecursors):
    precursor_table = outputs(PrecursorTable)
    shell("import-mmappet {dataset} > {precursor_table}")
    return precursor_table
```

Here `score()` accepts `PrecursorTable`, `FilteredPrecursors`, or
`IndexedFilteredPrecursors`, because all are `MmappetDataset` subclasses.
`query()` accepts `IndexedFilteredPrecursors`, because it also inherits from
`IndexedDataset`. Use multiple inheritance for combined requirements: "must be
both filtered precursors and indexed". Use a union for alternatives:
`PrecursorTable | FilteredPrecursors` means "either concrete contract is fine".
Mixed unions such as `PrecursorTable | str | None` additionally allow a plain
positional value or absence under the mixed-input rules above.

Unions are for inputs only. A rule output should be a concrete `Node`, not a
union, because necroflow needs one exact artifact type to choose the filename,
node identity, downstream type, and provenance shape. If two rules can produce
alternative formats, give each producer a concrete output type and let downstream
consumers accept the alternatives with a union input.

Keep structural or semantic checks close to pipeline construction with a
validator when a config path is imported from outside the DAG:

```python
from pathlib import Path


def validate(config):
    path = Path(config["precursors"])
    if path.suffix != ".mmappet" or not path.is_dir():
        raise ValueError("precursors must be a .mmappet directory")
    if not (path / "precursors.parquet").exists():
        raise ValueError("invalid mmappet dataset: missing precursors.parquet")
```

## Generic output typing

`outputs(ProcessedText)` is inferred as `ProcessedText`, retaining the output
contract for LSP completion and static checks. Existing declarations need no changes.
An explicit return annotation is optional:

```python
@command
def process_text(raw_text: RawText) -> ProcessedText:
    processed_text = outputs(ProcessedText)
    shell("tr '[:lower:]' '[:upper:]' < {raw_text} > {processed_text}")
    return processed_text
```

Multiple outputs infer `tuple[Bam, Log]`. Input annotations describe actual
artifact instances passed by callers and received by executable bodies. Decorated
commands preserve parameter types and Python argument binding, including
positional-only and keyword-only parameters. Bare `Node` accepts any artifact.
Dynamic Pipeline labels have no static subtype information; keep the direct
command result when precise typing matters.

Outputs are instances of their declared subclasses. Executable declarations use
a source-based construction recipe. Return
annotations do not replace explicit `outputs(...)` declarations.

## Command bodies

A rule can keep its command inside its declaration:

```python
from necroflow import shell
from necroflow import Resource, command, outputs


@command
def align(reads: Fastq, threads: Resource[int] = 4):
    bam = outputs(Bam)
    shell("align -t {threads} {reads} > {bam}")
    return bam
```

Declare fixed outputs first, then execute ordinary Python and register exactly
one `shell(template)`. Return only the declared artifacts. Use
`@command(repeat=2)` when execution options are needed.

```python
@command
def align(reads: Fastq, threads: Resource[int] = 4):
    bam = outputs(Bam)
    options = "-t {threads}" if threads > 1 else ""
    shell(f"align {options} {{reads}} > {{bam}}")
    return bam
```

The decorator analyses the signature and unconditional output-assignment prefix
once. On each call it applies defaults/resource overrides, creates typed artifacts
with assigned paths, and executes the original function in an isolated construction
context. `outputs(...)` retrieves those artifacts; `shell(...)` registers a template.
The wrapper validates the template and returned artifacts before interning the call.
Context is restored on success or failure. Paths exist as values, not necessarily
as files. Keep command composition in workflows; invoking another command from a
command body is rejected. Ordinary helpers may register shell in the active context.

The body runs on every call, including repeated/cache-hit constructions and CLI
inspection. Prints and side effects occur during construction, not job execution.
Avoid side effects; a failed body does not register a DAG call or create its files,
but user side effects cannot be rolled back. Closure state other than declared
artifact classes/output helpers is rejected; globals and helper implementations
are not automatically dependency-tracked. Represent result-affecting external
state explicitly as inputs/config.

Side effects happen whenever the graph is built, so this line is written by
`necroflow graph` and `--dry-run` too, and again when the call is already cached:

```python
@nf.command
def sort(bam: Bam):
    out = nf.outputs(Sorted)
    Path("history.log").open("a").write("sorted\n")  # don't
    nf.shell("samtools sort {bam} -o {out}")
    return out
```

A value captured from an enclosing function is rejected:

```python
def make_sort(level):
    @nf.command
    def sort(bam: Bam):
        out = nf.outputs(Sorted)
        nf.shell(f"samtools sort -l {level} " "{bam} -o {out}")
        return out

    return sort


make_sort(9)
# TypeError: command captures undeclared closure values: ['level']
```

A file the command reads without declaring it is invisible: edit `plot.py` and
the cached result is reused.

```python
@nf.command
def plot(table: Table):
    figure = nf.outputs(Figure)
    nf.shell("python plot.py {table} {figure}")
    return figure
```

Declare it as an input instead, and its content is tracked:

```python
@nf.command
def plot(script: Script, table: Table):
    figure = nf.outputs(Figure)
    nf.shell("python {script} {table} {figure}")
    return figure


P.script = nf.symlink(Script, "plot.py")
P.figure = plot(P.script, P.table)
```

## Building commands

Use ordinary Python inside the declaration: conditions, lists, helper functions.
Prefer placeholders for values needing shell quoting.

```python
def read_group(sample: str) -> str:
    return "-R {sample}" if sample else ""  # still a placeholder, still quoted


@nf.command
def align(fastq: Fastq, sample: str = "", sensitive: bool = False):
    bam = nf.outputs(Bam)
    options = ["--sensitive"] if sensitive else []
    options.append(read_group(sample))
    nf.shell(f"aligner {' '.join(options)} {{fastq}} > {{bam}}")
    return bam
```

Inputs and outputs are typed artifacts. To build a path from one, use `.path` and
quote the result yourself:

```python
@nf.command
def index(bam: Bam):
    done = nf.outputs(Done)
    prefix = shlex.quote(f"{bam.path}.idx")
    nf.shell(f"indexer --prefix {prefix} && touch {{done}}")
    return done
```

Register the finished template with `nf.shell(...)` exactly once; a second call
raises `ValueError: exactly one shell is allowed per command invocation`.

**Unlike Snakemake.** In a Snakemake `run:` block, each `shell()` call runs its
command there and then, at job time, so several calls run several commands in
turn. A necroflow body runs while the graph is being built, long before anything
executes. `shell()` runs nothing; it only records the command template. That one template
*is* the call's command: it is rendered once, its container prefix picks the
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

Python evaluates f-strings first. Write `f"tool {options} {{reads}}"` to
interpolate the local `options` value while preserving `{reads}` for necroflow.
Ordinary strings need only single braces: `"tool {reads}"`.
Literal shell braces must be doubled in the returned template; for example,
`"awk '{{print $1}}' {reads} > {bam}"`. Inside an f-string those literal braces
need four braces in source. Shell variables such as `$HOME` need no escaping;
write `${{HOME}}` when using shell's braced form in an ordinary template.

```python
# ordinary string: double the braces that belong to awk
nf.shell("awk '{{print $1}}' {reads} > {out}")
# shell runs: awk '{print $1}' <reads> > <out>

# f-string: Python halves the braces once, necroflow halves them again
column = 2
nf.shell(f"awk '{{{{print ${column}}}}}' {{reads}} > {{out}}")
# shell runs: awk '{print $2}' <reads> > <out>

# shell variables: plain form as is, braced form doubled
nf.shell("echo $HOME ${{HOME}}_backup > {out}")
# shell runs: echo $HOME ${HOME}_backup > <out>
```

Keep dynamic arguments as placeholders so necroflow can quote them. Values
already interpolated by Python cannot be automatically quoted afterward, and
any literal braces they contain must be escaped before template rendering.
Expansion happens once: braces inside substituted paths or config values stay
literal. shell templates use the existing renderer without a second interpolation pass.

```python
# good: placeholder, quoted by necroflow
nf.shell("printf '%s\\n' {label} > {out}")
# label="my sample {x}" writes one line: my sample {x}

# bad: Python pastes the value in, unquoted
nf.shell(f"printf '%s\\n' {label} > {{out}}")
# label="my sample" writes two lines: my, sample
# label="a{x}" fails: ValueError: ... unknown placeholders: ['x']
```

## Variadic shell argument formats

List and tuple artifact inputs support three forms. Order and duplicate inputs are preserved.

| Placeholder | Expansion | Quoting |
|---|---|---|
| `{files}` | `file0 file1` | Each path separately |
| `{files:flag=-f}` | `-f file0 -f file1` | Each flag/path separately |
| `{files:sep=,}` | `file0,file1` | Join raw paths, then quote the whole argument |

```python
class InputFile(nf.Node):
    filename = "input.txt"


class Report(nf.Node):
    filename = "report.txt"


@nf.command
def analyse_files(files: list[InputFile]):
    report = nf.outputs(Report)
    if not files:
        raise ValueError("at least one input is required")
    nf.shell("analyse {files:flag=-f} > {report}")
    return report


@nf.workflow
def analysis(P, config):
    inputs = [nf.symlink(InputFile, path) for path in config["paths"]]
    P.report = analyse_files(inputs)
```

With three paths the shell runs `analyse -f file0 -f file1 -f file2 > report.txt`
(full node paths in practice). Other tools want other conventions:

```python
nf.shell("analyse --files {files:sep=,} > {report}")
# analyse --files file0,file1,file2 > report.txt

nf.shell("analyse -f {files} > {report}")
# analyse -f file0 file1 file2 > report.txt

nf.shell(f"analyse {options} {{files:flag=-f}} > {{report}}")
# in an f-string, double the braces that are for necroflow
```

The program must accept the chosen command-line convention. `flag=` and `sep=`
are mutually exclusive, nonempty options; unknown collection formats are errors.
Empty collections emit no arguments for the default/flag forms and one empty argument
for `sep=`. Reject empty inputs in the declaration if the tool requires files.
A path containing the separator is ambiguous to the tool's list parser; shell
quoting preserves argument boundaries but cannot escape its internal format.

## Command work directories

Commands may use the built-in `{workdir}` placeholder to refer to the call's
provenance folder: `nodes/{rule}/{provenance_hash}` by default.

```python
@nf.command
def compute(input: Input):
    result = nf.outputs(Result)
    nf.shell("dosomething --tmp {workdir}/scratch -o {result}")
    return result
```

The directory is created before the command runs. Before each attempt, including
each retry under `repeat`, necroflow deletes the call's declared outputs left over
from earlier, so a command never finds its own prior output. Other files under
`{workdir}`, such as scratch subdirectories, are kept: the directory is part of
the cached result.

Don't keep anything you want to reuse later, such as a download cache, in
`{workdir}`: change an argument and the call gets a new, empty folder. Keep it
outside `nodes/` and pass its path as an argument. Only the path string is hashed,
so its contents should affect speed, never results.

```python
@nf.command
def fetch(ids: Ids, cache_dir: str):
    table = nf.outputs(Table)
    nf.shell("fetch --cache {cache_dir} {ids} -o {table}")
    return table
```

Declared inputs, config values, and outputs may be unused by a command; they
still participate in identity. Any placeholder in a template must be a declared
input or output, a command-visible constraint, or a built-in placeholder such as
`{workdir}`.

## Resources

`Resource[T]` marks a scheduler quantity, not a scalar setting. It requires a
positive default and can be overridden by keyword, e.g. `align(P, reads, threads=8)`.
Resources are excluded from the provenance hash. Ordinary settings
remain hashed. The annotation is an `Annotated` alias, so static analyzers see the
declared type rather than a wrapper. Supported types are `int`, `float`, and
`str` (numeric/unit strings). Quantities must be finite and positive; threads
require integers. Float resources support fractional scheduler caps.
Use `from necroflow import memory_bytes` and
`ram: Resource[int] = memory_bytes("16G")` for integer byte counts
(`G` is decimal, `Gi` is binary). Runtime resource parsing also accepts unit strings
for integer quantities. Executable declarations require concrete integer threads;
`threads="all"` is unsupported. Scheduling caps do not change arguments after
the body has executed. Resource branches in the body must preserve dependencies,
output schema, and semantic results.

Resource requests are attached to each call. New Resource declarations with
conflicting requests for the same canonical call raise a compilation error;
a common resource-file override can resolve the conflict. Decorator keyword constraints
retain their previous first-declaration deduplication behavior.

```python
@nf.command
def align(
    reads: Fastq,
    threads: nf.Resource[int] = 4,
    ram: nf.Resource[int] = nf.memory_bytes(
        "16G"
    ),  # 16000000000; "16Gi" is 17179869184
    gpu: nf.Resource[float] = 0.5,  # fractional caps are fine
):
    bam = nf.outputs(Bam)
    nf.shell("aligner -t {threads} -m {ram} {reads} > {bam}")
    return bam
```

```python
P.a = align(P.reads_a, threads=8)  # override by keyword; folder as with 4
P.b = align(P.reads_b, ram="32G")  # unit strings work too

align(P.reads_a, threads=4)
# ValueError: conflicting resource requests (same call as P.a, which asked for 8)
align(P.reads_c, threads=0)
# ValueError: resource 'threads' must be positive, got 0
align(P.reads_c, threads="all")
# ValueError: executable commands require concrete threads; replace 'all' with an integer
```

Use `--resources workstation.toml` to override declared resources automatically;
see [resource files](cli.md#resource-files). Python callers can supply the same
mapping as `DAG(nodes_dir, resources={"align": {"threads": 8}})`. This policy is
scoped to that DAG and never mutates module-level rule defaults. It applies to
existing explicitly declared constraints as well as Resource parameters.

## Declaring programs with `{tool:NAME}`

**Tagging programs is optional.** Commands work without it. Writing `{tool:NAME}`
where a command starts a program renders as the plain program name, and also
tells `run --preflight` to check that the program is installed:

```python
@command
def sort_bam(bam: Bam):
    sorted_bam = outputs(SortedBam)
    shell("{tool:samtools} sort {bam} -o {sorted_bam}")  # runs: samtools sort ...
    return sorted_bam
```

Tag every program in a pipe to have each one checked:
`"{tool:samtools} view {bam} | {tool:gzip} > {out}"`. A name containing `/`
is checked as an executable file. Untagged programs are simply not checked. Only the template a call actually registered is checked, so a
program in an `if` branch that did not run is not required.

## Container execution

A rule runs its command in a container when the command starts with `{name}:`
and `name` is an input annotated exactly `Container`. The image is ordinary
config, usually read from the job TOML:

```toml
[images.salmon]
image    = "quay.io/biocontainers/salmon@sha256:..."
platform = "linux/amd64"
# runtime  = "podman"  # optional; "docker" (default) or "podman"
# run_args = [...]     # optional; replaces the runtime's default run args
```

```python
from necroflow import Container, command, outputs


@command(threads=1)
def index(fasta: Reference, env: Container):
    index = outputs(Index)
    shell("{env}:salmon index --threads {threads} -t {fasta} -i {index}")
    return index


def pipeline(p, cfg):
    salmon = Container(**cfg["images"]["salmon"])
    p.index = index(p, p.fasta, env=salmon)
```

`Container(image, platform, run_args=None, runtime="docker")` is a read-only
mapping. It requires a `@sha256:` digest and a platform, and never contacts the
runtime. Because it is config, runtime, image, platform, and run args enter the
provenance of the consumer and its descendants; changing any of them yields new
paths, and switching back reuses the old ones. Docker and Podman results
therefore never share cache entries. The `runtime` key is stored only for
Podman, so Docker settings keep the identities they had before runtimes were
selectable.

`run_args=None` selects `Container.DEFAULT_RUN_ARGS[runtime]`. For Docker these
are `--rm --init --pull=missing --user={uid}:{gid} --env=HOME=/tmp`; Podman adds
`--userns=keep-id`, because rootless Podman otherwise maps `--user` to a
subordinate host ID that cannot write to the call workdir. `{uid}` and `{gid}`
are expanded only at launch, so identities do not depend on the user.

Prefix rules:

- A leading `{x}:` whose `x` is not a `Container` input is left unchanged.
- A `Container` input without a prefix is plain config; the command runs on the host.
- Constructed commands select a container with `shell("{env}:" + body)`.
  The template is rendered once after removing the prefix.
- The prefix covers the complete shell command, including pipes and redirections.
  The container shell is `/bin/sh -c`; `shellpath` applies to host commands only.
  Multi-line commands that should stop on the first error need `set -e`.

Necroflow launches `docker run` or `podman run`. Framework-owned arguments follow
the user run args and cannot be overridden: `--platform`, one read-only bind per
Node input at its node-store path (sourced from the resolved path, so a symlinked
input exposes only its target), a writable bind of the call workdir used as
`--workdir`, and `--entrypoint=/bin/sh`. Plain config values never create mounts.
Directory inputs containing symlinks that point outside the directory are
unsupported. Paths containing `,`, `"`, or newlines are rejected.

Rootless Podman refuses to start if `/etc/subuid` or `/etc/subgid` maps the
user's own ID to that user (`the specified mapping ... includes the user UID`).
Podman support is tested rootless with Podman 4.9.

## Reserved names

`threads: Resource[int]` is a resource declaration and is allowed.
An ordinary input or output name may not collide with the built-in placeholders `workdir`, `constraint`, and `tool`, with a constraint the rule
declares, or with the implicit `threads` default every rule carries even without
an explicit resource declaration. `@command` raises `ValueError` at declaration time, not
at call time, naming the colliding names. `{constraint:name}` is an explicit,
self-documenting alternative to the plain placeholder form — not a way to
disambiguate a shadowed name, since shadowing is rejected outright.

## External-file ingestion

```python
from necroflow import symlink, workflow


@workflow
def build(P, config):
    P.fastq = symlink(Fastq, config["reads"])
```

`symlink(Type, path)` returns an instance of the concrete Node subclass using
its declared filename. It accepts string or text `PathLike` paths. Workflow
ownership is implicit; outside workflows use `symlink(Type, path, pipeline=P)`.
An explicit owner overrides the active context for that call. Labels remain
explicit, construction creates no files, and finished Pipelines reject new calls.

The generated rule is named `symlink_<TypeName>` with output name `file`.
Fingerprints include the qualified artifact type, filename, path text, and usual
shell policy, so the same type/path deduplicates within a shared DAG regardless
of labels or call locations. Distinct qualified types retain distinct identities.
External bytes participate in normal content-change detection after ingestion;
see [external dataset ingestion](caching.md#external-dataset-ingestion).

For custom rule names or input/output names use `symlink_file_rule(...)`.
`@symlink_file` has been removed; replace its declarations/calls with the helper.
Generated rule identities can change existing provenance folders.

## Local variables and Pipeline labels

Pipeline labels are write-once. Assigning a second Node to the same attribute
or item label raises `ValueError`:

```python
P.current = write_text(P, text=config["text"])
P.current = uppercase(P, P.current)  # ValueError: current is already assigned
```

This keeps every Pipeline label bound to one unambiguous Node for the lifetime
of the Pipeline. A label used by `.requests`, result-copy creation, graph
inspection, or `P.current` therefore always identifies the same Node. Allowing
reassignment would make earlier Nodes inaccessible under that label and make a
request for `current` dependent on when it was resolved.

Command results do not need labels immediately. Ordinary Python variables can hold
and rebind intermediate Nodes:

```python
from necroflow import workflow


@workflow
def text_pipeline(P, config):
    current = write_text(text=config["text"])
    current = uppercase(current)
    current = add_prefix(current)

    P.result = current
```

Rebinding `current` replaces the local reference; it does not mutate a Node.
Each rule call creates and interns a new Node in the shared DAG. Only the final
Node above receives the public Pipeline label `result`.
What needs to be noted, is that the not-last version of Node cannot be requested and to bypass that a user must actually come up with a unique name.
The same is the case for loops, see below.

Requiring `P.sinks()` still executes the final Node's unlabelled ancestors. An
unlabelled Node disconnected from every required output is not executed.

This pattern is useful for sequential transformations. When every loop
iteration should remain visible as a result, use a prefixed subpipeline view:

```python
from necroflow import workflow


@workflow
def step_pipeline(P: Pipeline, source, step) -> None:
    P.result = process(source, mode=step)


for i, step in enumerate(steps):
    step_pipeline(P.subpipeline(f"steps/{i}"), step_node, step)
```

This creates requestable labels such as `steps/0/result`. A subpipeline is a
view over its root: it shares the complete label/node collections, DAG, and
shell policy, while attribute and item access through the view adds its prefix.
Nested calls compose prefixes. Prefixes remain outside both fingerprints, so
equivalent calls under different prefixes return the same canonical Node.

See the [complete runnable example](../examples/local_variables.py).

The idiomatic pattern for multi-sample or multi-condition work is one shared
`DAG` and a separate `Pipeline(dag)` per config. Equivalent rule calls are
interned immediately; after each workflow, call `P.finish()`, then
`dag.require(P.sinks())` or require explicitly selected labels. The CLI calls
`finish()` automatically after a successful workflow return.
Attribute and item labels (`P.result` and `P["result"]`) share one namespace.
Item labels may be canonical relative POSIX paths, so generated targets can use
`P[f"{dataset}/{config}"]`; request them with the identical string. Components
must be non-empty, non-dot-prefixed, and neither `.` nor `..`; absolute paths and
non-canonical separators are rejected. Components and complete visible result
paths are checked by encoded byte length against Linux `NAME_MAX` and `PATH_MAX`.
Labels that collide with Pipeline API attributes such as `nodes` are item-only.

## Composing pipeline fragments

`@nf.workflow` makes its first argument the active Pipeline, so rule calls inside
it need no explicit owner. Ordinary helpers inherit the active Pipeline; helpers
that switch to another view must be decorated or pass it to rules explicitly.
Returning a Node does not publish it: labels require `P.name = node` or
`P[label] = node`. See
[the workflow context](rule-call-lifecycle.md#2-the-workflow-supplies-the-compiling-pipeline)
for explicit-owner calls and errors.

Several fragments can contribute to one public workflow by adding their labelled
Nodes to the same Pipeline:

```python
import necroflow as nf


@nf.workflow
def add_alignment(P, config):
    P.fastq = nf.symlink(Fastq, config["path"])
    P.bam = align(P.fastq, ref=config["ref"])


@nf.workflow
def rna_pipeline(P, config):
    add_alignment(P, config)
    P.counts = count(P.bam, gene_model=config["gene_model"])
```

Fragments share one label namespace, so their labels must not conflict.

## Conditional pipelines

Workflow functions are plain Python, so `if/else` branching on config values works naturally:

```python
@nf.workflow
def my_pipeline(P: nf.Pipeline, config: dict) -> None:
    P.a = align(path=config["path"], ref=config["ref"])
    if config["call_variants"]:
        P.result = call_snps(P.a)
    else:
        P.result = count_reads(P.a)
```

The branching config value (`config["call_variants"]`) does not need to be passed to any node. The rule name already encodes which branch was taken in the fingerprint, so `call_snps` and `count_reads` always produce distinct output paths regardless.

Two pipelines sharing the same upstream config (e.g. same `path` and `ref`) will reuse the `align` output — recognised as a cache hit — even if they take different branches downstream.

## Construction boundary

`P.finish()` freezes the root and every view. Later rule calls, label
assignments, and subpipeline creation raise `RuntimeError`; the rule guard runs
before fingerprinting and interning, so a late call cannot leave an orphan in
the DAG. Only the root may finish construction. `P.sinks()` is available after
this boundary because only then is the complete public label graph known.

## Inspecting a pipeline

From the command line, render the requested job DAG without executing it:

```bash
necroflow graph job.toml
necroflow graph --output graph.dot job.toml
```

The same rendering is available from Python:

```python
from necroflow import DAG, Pipeline

dag = DAG("results")
P = Pipeline(dag)
rna_pipeline(P, config)
P.finish()
print(P)  # Graphviz DOT to stdout
P.save("pipeline.dot")  # same render to a file

dag.save("dag.txt")  # works on DAG too

for node in P.nodes:
    print(node.rule_call.resolve())  # fully-resolved shell command
```

## Command declaration class

`Command` is the declaration class returned by `@command`,
`text_file_rule(...)`, and `symlink_file_rule(...)`. It is available as `from necroflow import Command`.
Calling a Command compiles output Nodes; `RuleCall` remains the invocation/execution
object. Use `Command` for type checks, not direct construction.

[Previous: Config Validation](config-validation.md) | [README](../README.md) | [Next: Command-Call Lifecycle](rule-call-lifecycle.md)
