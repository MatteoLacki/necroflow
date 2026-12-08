[![CI](https://github.com/MatteoLacki/necroflow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MatteoLacki/necroflow/actions/workflows/ci.yml)
[![CI platforms](https://img.shields.io/badge/CI-Linux%20%7C%20macOS-blue)](https://github.com/MatteoLacki/necroflow/actions/workflows/ci.yml)
[![CI Python](https://img.shields.io/badge/CI%20Python-3.11--3.15-blue)](https://github.com/MatteoLacki/necroflow/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/necroflow)](https://pypi.org/project/necroflow/)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.21371562.svg)](https://doi.org/10.5281/zenodo.21371562)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

# necroflow

<p align="center"><img src="images/logo.png" width="200" alt="necroflow logo"></p>

Python pipeline framework: define nodes and rules, wire them into pipelines, run with automatic parallelism and caching. Dead simple.

## Example pipeline

```python
# pipeline.py
import necroflow as nf

class Fastq(nf.Node):                                               # Nodes
    filename = "reads.fastq.gz"                                     #
                                                                    # typed files
class Bam(nf.Node):                                                 # a pipeline reads
    filename = "aligned.bam"                                        # and writes
                                                                    #
class Counts(nf.Node):                                              #
    filename = "counts.txt"                                         #


@nf.command                                                         # Rules
def align(fastq: Fastq, ref: str, threads: nf.Resource[int] = 4):   #
    bam = nf.outputs(Bam)                                           # make output Nodes
    nf.shell("bwa mem -t {threads} {ref} {fastq} > {bam}")          # from input Nodes
    return bam                                                      # with a shell command
                                                                    #
@nf.command                                                         #
def count(bam: Bam, gene_model: str):                               #
    counts = nf.outputs(Counts)                                     #
    nf.shell("featureCounts -a {gene_model} {bam} -o {counts}")     #
    return counts                                                   #


@nf.workflow                                                        # Workflow
def rna_pipeline(P: nf.Pipeline, config: dict) -> None:             #
    P.fastq = nf.symlink(Fastq, config["path"])                     # wires rules together
    P.bam = align(P.fastq, ref=config["ref"])                       # for one config
    P.counts = count(P.bam, gene_model=config["gene_model"])        # and names the results
```

## Reusable subpipelines

`P.subpipeline(prefix)` returns a view over the same Pipeline. Assignments through the view are registered on the root with the prefix, while rule identity and DAG deduplication remain unchanged:

```python
import necroflow as nf

@nf.workflow
def sample_pipeline(P: Pipeline, reference, sample: dict) -> None:
    P.fastq = symlink(Fastq, sample["reads"])
    P.bam = align(P.fastq, ref=reference)
    P.counts = count(P.bam, gene_model=sample["gene_model"])

@nf.workflow
def cohort_pipeline(P: Pipeline, config: dict) -> None:
    for sample in config["samples"]:
        sample_pipeline(
            P.subpipeline(f"samples/{sample['name']}"),
            config["reference"],
            sample,
        )
```

The resulting labels include `samples/A/bam` and `samples/A/counts`. Prefixes are request/result names only and never enter fingerprints. The CLI calls `P.finish()` after a successful workflow return. Direct Python callers must finish the root before selecting `P.sinks()`; finishing freezes the root and every subpipeline view.

## Run from the CLI

Create a job TOML that references the workflow, carries the concrete parameters for one run, and selects what to produce.

```toml
# job.toml
".pipeline" = "pipeline.py:rna_pipeline" # from pipeline import rna_pipeline
".requests" = ["counts"]

path = "/data/s1.fastq.gz"
ref = "hg38"
gene_model = "gencode_v44"
```

Run it with the `necroflow` command:

```bash
necroflow job.toml
```

Assignments such as `P.counts = ...` give Nodes public Pipeline labels, which
`.requests` selects. The run executes `counts` and all its ancestors, then copies
the requested output to `results/job/latest/counts/counts.txt`. If `.requests` is
omitted, necroflow requests every labelled sink Node.

By default, real cached node outputs go under `nodes/`, while user-facing results and `manifest.toml` go under `results/`, with one timestamped snapshot per changed run and `latest` pointing at the newest. Use explicit roots when you want them elsewhere:

```bash
necroflow --nodes-dir nodes --results-dir results job.toml
```

For many runs, use multiple job TOMLs or `__grid` values inside one job TOML:

```toml
".pipeline" = "pipeline.py:rna_pipeline"

path__grid = ["/data/s1.fastq.gz", "/data/s2.fastq.gz"]
ref = "hg38"
gene_model = "gencode_v44"
```

The same pipeline can also be assembled and executed from Python directly; see [Rules and typed outputs](docs/rules.md) and [Executor, classification, scheduling, and cleanup](docs/executor.md). See [Command-line interface](docs/cli.md) and [Job TOML and parameter grids](docs/job-toml.md) for the full CLI format.

## Core ideas

- **Rules** describe how to produce outputs from inputs — shell command templates with typed I/O and lint-clean `name = outputs(Node)` declarations.
- **Workflows** wire rule calls together for a single config using a `Pipeline` for labels; prefixed subpipeline views make reusable loop-generated outputs requestable.
- **DAG** runs many pipelines at once, deduplicating shared upstream work across samples automatically.
- **Paths** are derived from a lineage-derived fingerprint of the full input chain — same inputs always produce the same path, different inputs produce different paths. The filesystem is the cache.


## Install

We support Linux and macOS. No native Windows; try [WSL](https://learn.microsoft.com/windows/wsl/).
Requires Python >=3.11.

```bash
pip install necroflow
```

Optional extras:

```bash
pip install "necroflow[validation]"  # Cerberus config validation
pip install "necroflow[mcp]"         # necroflow-mcp server for agents
```

## Where outputs live

`DAG("some-dir")` writes real lineage-addressed node outputs directly under that directory. The CLI defaults to a split layout: canonical cached outputs under `nodes/`, plus per-job copies and `manifest.toml` files under `results/`. Linux and macOS opportunistically use filesystem copy-on-write cloning, so only requested outputs can require additional physical storage. See [Where outputs live](docs/outputs.md) for the full layout.


## Examples

Start with the canonical workflow in [examples/canonical](examples/canonical/),
or copy it with `necroflow init my-workflow`.

## Manual

- [Where outputs live](docs/outputs.md)
- [Caching](docs/caching.md)
- [Command-line interface](docs/cli.md)
- [Job TOML and parameter grids](docs/job-toml.md)
- [Config validation](docs/config-validation.md)
- [Rules and typed outputs](docs/rules.md)
- [Compact class columns: node declaration formatting](skills/compact_cols.md)
- [Command-call lifecycle and pipeline internals](docs/rule-call-lifecycle.md)
- [Generated config files](docs/generated-config-files.md)
- [Executor, classification, scheduling, and cleanup](docs/executor.md)
- [Scheduler internals](docs/schedulers.md)
- [Manuscript argument conspect](docs/paper-arguments.md)
- [Release checklist](docs/release.md)
- [Development](docs/development.md)
- [Doctor preflight checks](docs/doctor.md)


## Main features and comparison with other pipeline frameworks

Compact overview of the current software surface, see [features.txt](features.txt).

For agents writing or operating pipelines, start with the
[usage skill](src/necroflow/skills/use-necroflow/SKILL.md): one complete example,
inspection commands, and common mistakes. Every installation includes it:
`necroflow guide`. Framework contributors start with [AGENTS.md](AGENTS.md).

See [COMPARISON.md](COMPARISON.md) for a detailed comparison with Snakemake, Nextflow, Luigi, CWL/WDL, and Prefect/Airflow across 20 axes.

See [COMPARISON_PYDRA.md](COMPARISON_PYDRA.md) for a feature comparison with Pydra
and a [runnable Pydra port](examples/pydra_canonical/) of the canonical test pipeline
(`make pydra-example`, `make pydra-test`).

## What is not yet implemented

- Cluster / cloud backends

Inline commands and machine-specific resource files are supported:
`necroflow run --resources workstation.toml job.toml`. See
[resource declarations](docs/rules.md#resources) and
[resource files](docs/cli.md#resource-files). Resource parameters stay outside
node identity; legacy command declarations remain supported.
