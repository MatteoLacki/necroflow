# Job TOML and Parameter Grids

[Previous: Command-Line Interface](cli.md) | [README](../README.md) | [Next: Config Validation](config-validation.md)

## Job TOML format

An toml-based job config,
```toml
# job.toml
# required unless --pipeline is given — path resolved from the directory
# where necroflow is invoked
".pipeline" = "path/to/factory.py:function_name"

# optional — Pipeline labels to request (defaults to all sink labels)
".requests" = ["counts", "dataset/qc"]

# user config — passed as the second workflow argument after Pipeline
ref    = "hg38"
sample = "NA12878"
```

should be executed with

```bash
necroflow run job.toml
```

Keys starting with `.` are necroflow metadata and are stripped before the dict
reaches the workflow. User config can freely use names such as `pipeline` or `request`.
The loaded callable must have the shape `build_workflow(P: Pipeline, config: dict) ->
None`. Necroflow constructs `P` with `--nodes-dir` and `--shellpath` before
invoking the workflow.

`--pipeline PATH.py:FUNCTION` and repeatable `--request LABEL` on the command
line take precedence over `.pipeline` and `.requests` for every job given; see
[Command-Line Interface](cli.md).

`.requests` must be an array of strings. Each string is an exact Pipeline label;
labels may be canonical relative POSIX paths such as `dataset/qc`. The visible
result is then nested at `results/<job>/<datetime>/dataset/qc/<filename>`.

Job names must be unique within one CLI invocation. Two files such as
`sample_a/job.toml` and `sample_b/job.toml` both produce the name `job` and are
rejected before execution. The error names both source files; rename one job
TOML file to give it a distinct name.

## Parameter grids

**A grid is a product of possibilities.** List the options for each parameter and
necroflow runs every combination of them, all from one job file:

```toml
# experiment.toml
".pipeline"   = "factory.py:factory"
ref__grid     = ["hg38", "mm10"]
aligner__grid = ["bwa", "bowtie2"]
```

This is 2 references × 2 aligners = 4 runs:

| Run (result folder) | `ref` | `aligner` |
|---|---|---|
| `experiment__hg38__bwa` | `hg38` | `bwa` |
| `experiment__hg38__bowtie2` | `hg38` | `bowtie2` |
| `experiment__mm10__bwa` | `mm10` | `bwa` |
| `experiment__mm10__bowtie2` | `mm10` | `bowtie2` |

Options multiply: one more line, `min_quality__grid = [10, 20, 30]`, makes it
2 × 2 × 3 = 12 runs. Work that runs have in common is done only once, because they
share one DAG.
This is useful for exploring different pipeline parameters during pipeline construction
and pipeline evaluation as such.

Any TOML key ending in `__grid` is such a list; each run sees the key without the
suffix, holding one of the values.

A parameter that is itself a list is therefore grided as a list of lists; each
inner list is one value and is not expanded further:

```toml
adapters__grid = [["AGATCGG", "CTGTCTC"], ["TGGAATTC"]]
```

This gives two runs, with `adapters = ["AGATCGG", "CTGTCTC"]` and
`adapters = ["TGGAATTC"]`, named `job__adapters+'AGATCGG'-'CTGTCTC'` and
`job__adapters+'TGGAATTC'`. For readable names, put the list in a table, grid
the table as an array of tables, and name each alternative with `.label`:

```toml
[[trim__grid]]
".label" = "truseq"
adapters = ["AGATCGG", "CTGTCTC"]

[[trim__grid]]
".label" = "smallrna"
adapters = ["TGGAATTC"]
```

The runs are then `job__truseq` and `job__smallrna`, and the workflow reads
`config["trim"]["adapters"]`.

Result-folder labels are short and deduplicated. A parameter's value is written bare, without its
key, whenever that value set cannot be confused with any other grid parameter's;
otherwise the shortened key name is kept as a `key=value` prefix to disambiguate.
Two nested parameter paths that shorten to the same trailing key name (e.g.
`model.width__grid` and `optim.width__grid`) are rejected rather than silently
colliding.

Expanded configuration names must also be unique. If grid values or `.label`
markers produce the same result name after sanitization, the CLI reports the job
file and both configuration numbers before execution. Change those values or
markers to give each configuration a distinct name.

Pass `--long-names` to use full nested parameter paths instead:
`experiment__ref+hg38__aligner+bwa`, `experiment__ref+hg38__aligner+bowtie2`, etc.
Grid expansion also applies to `pipeline` itself, so a single job TOML can fan
out across different workflow functions.

## Table inheritance with `.extends`

Within one job TOML, a top-level table can inherit another table by its dotted
path. The tables merge deeply and the child's values win:

```toml
[base]
value = "base"
[base.nested]
shared = "base"

[child]
".extends" = "base"
value = "child"      # child = {value = "child", nested = {shared = "base"}}
```

Inheritance resolves after grid expansion, may chain, and rejects cycles and
missing or non-table bases.

## Patches and `--config`

`--patch PATCH.toml` merges a TOML file over every job given, before grid
expansion. Patches are repeatable and apply in order; paths are taken as given
and nothing inside a patch is resolved relative to it. A typical use keeps
requests apart from the job:

```toml
# quick.toml
".requests" = ["counts", "qc"]
```

```bash
necroflow run --patch quick.toml job.toml
```

Tables merge key by key; any other value, arrays included, is replaced. A patch
key also replaces its other grid form: `x` replaces `x__grid` and `x__grid`
replaces `x`, so a patch can fix a gridded value or grid a fixed one.

For a single value, `--config KEY=VALUE` works like Snakemake's option of the
same name, without writing a file:

```bash
necroflow run --config sample.fastq=/data/s7.fastq.gz --config threads=8 job.toml
```

Dotted keys reach nested tables, so `sample.fastq` is `fastq` in `[sample]`.
`VALUE` is read as a TOML value: `8` is an integer, `false` a boolean and
`[1, 2]` an array. Text that is not valid TOML is kept as a string, so paths need
no quotes; quote TOML-style to keep a string that would parse, as in
`--config 'name="true"'`. Each setting is merged like a one-key patch, so
`--config 'x__grid=[1, 2]'` grids `x` and `--config x=1` replaces `x__grid`.
Values are single values or arrays of them; tables, inline or inside an array,
are rejected and belong in a patch file. Keys containing dots cannot be
addressed.

## Config tables

`--configtable TABLE.tsv` (or `.csv`) runs every job given once per table row,
as a sample sheet does:

```
id   sample.fastq        sample.reference   do_sort
S1   /data/s1.fastq.gz   /refs/hg38_bwa     true
S2   /data/s2.fastq.gz   /refs/mm10_bwa     false
```

```bash
necroflow run --configtable samples.tsv job.toml
```

- Columns are dotted keys, as in `--config`, and must name keys the job
  already has after patches, plain or gridded. Any other column stops the run
  with an error listing it, which catches typos. Metadata columns such as
  `.requests` and `.pipeline` may be added even when the job lacks them.
- Cells are read like `--config` values: TOML if valid, otherwise a string;
  tables are rejected. Empty cells are an error.
- An optional `id` column names each row's results, here `results/job__S1/`
  and `results/job__S2/`. Without it rows are named `job__row+1`,
  `job__row+2`, ... The `id` column is not passed to the workflow.
- A column `x` replaces the job's `x__grid`; the job's remaining grids still
  expand within each row, so results are rows × grids.

Precedence, lowest first: job TOML, patches in order, the table row, `--config`
values in order, then `--pipeline` and `--request`. Results keep the job file's
name, extended by the row's name when a table is given. In Python, pass
`iter_job_configs(path, patches=[...], config_table=..., config_settings=[...])`.

Each result snapshot keeps the job as it ran, all of the above applied, as
`results/<job>/<datetime>/<job>.toml`; running that file reruns the same job.
See [Where outputs live](outputs.md).

[Previous: Command-Line Interface](cli.md) | [README](../README.md) | [Next: Config Validation](config-validation.md)
