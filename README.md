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

Pipeline `P` gathers user-requestable artifacts.

It is easy to reuse rules and entire workflows in other workflows.

`P.subpipeline(prefix)` returns a view over the same Pipeline. Assignments through the view are registered on the root with the prefix, while rule identity and DAG deduplication remain unchanged:

```python
# cohort.py
import necroflow as nf
from pipeline import rna_pipeline


@nf.workflow
def cohort_pipeline(P: nf.Pipeline, config: dict) -> None:
    for sample in config["samples"]:
        rna_pipeline(P.subpipeline(f"samples/{sample['name']}"), config | sample)
```

The resulting labels include `samples/A/bam` and `samples/A/counts`. 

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
the requested output to `results/job/<datetime>/counts/counts.txt`, where
`<datetime>` is the UTC time the results were published. If `.requests` is
omitted, necroflow requests every labelled sink Node.

For many runs, use multiple job TOMLs or `__grid` values inside one job TOML:

```toml
".pipeline" = "pipeline.py:rna_pipeline"

path__grid = ["/data/s1.fastq.gz", "/data/s2.fastq.gz"]
ref = "hg38"
gene_model = "gencode_v44"
```

A grid simply defines a product of possible outcomes. To run a job once per row
of a sample sheet, pass `--configtable samples.tsv`; its columns are dotted job
keys such as `sample.fastq`. Without editing the job, `--patch PATCH.toml`,
`--config KEY=VALUE` (as in Snakemake), `--request LABEL` and
`--pipeline PATH.py:FUNCTION` override parts of it.

The same pipeline can also be assembled and executed from Python directly; see [Rules and typed outputs](docs/rules.md) and [Executor, classification, scheduling, and cleanup](docs/executor.md). See [Command-line interface](docs/cli.md) and [Job TOML and parameter grids](docs/job-toml.md) for the full CLI format.

## The node store

Every rule call gets its own folder under `nodes/`. Running `job.toml` above gives:

```text
nodes/
  symlink_Fastq/<provenance_hash>/
    reads.fastq.gz            # link to /data/s1.fastq.gz
    .rip/
  align/<provenance_hash>/
    aligned.bam               # the outputs of the call
    .rip/                     # its metadata
      dependencies.toml       # arguments, parents, and what they contained
      job.log                 # stdout and stderr of the command
  count/<provenance_hash>/
    counts.txt
    .rip/
```

The `provenance_hash` is computed from the rule, its argument values, and the
hashes of the parent calls. It says how a file is made, not what is in it, so
every location is known before anything runs. The same call always maps to the
same folder and is done only once, also when many pipelines share it; changing an
argument gives a new folder and leaves the old results alone.

File contents are hashed too, to decide whether a call has to rerun. See [Caching](docs/caching.md).

## Results

The same run copies what `job.toml` requested, here only `counts`, into a folder
named after the job file:

```text
results/
  job/
    2026-12-08T05-35-05Z/     # one snapshot, named by UTC time
      counts/counts.txt       # copy of nodes/count/<provenance_hash>/counts.txt
      manifest.toml           # where each copy came from, and its content hash
      execution.toml          # what ran, and how long it took
      job.toml                # the job's final config; reruns this job
```

Per-job copies and `manifest.toml` files get stored by default under `results/`, with one
snapshot per changed run, named by its UTC creation time. Each snapshot's
`<job>.toml` holds the job's config after every override, so
`necroflow run results/job/<datetime>/job.toml`, run from the project folder,
rebuilds that job into the same job folder. Linux
and macOS opportunistically use filesystem copy-on-write cloning, so only
requested outputs can require additional physical storage. See [Where outputs live](docs/outputs.md).


## Container support

A rule runs in a container when it takes an `nf.Container` input and its command
starts with that input's name, here `{env}:`. Adding one to `pipeline.py`:

```python
class Stats(nf.Node):
    filename = "flagstat.txt"


@nf.command
def flagstat(bam: Bam, env: nf.Container):
    stats = nf.outputs(Stats)
    nf.shell("{env}:samtools flagstat {bam} > {stats}")
    return stats
```

The image is ordinary config. In the workflow:

```python
P.stats = flagstat(P.bam, env=nf.Container(**config["samtools"]))
```

and in `job.toml`, adding `"stats"` to `.requests`:

```toml
[samtools]
image = "quay.io/biocontainers/samtools@sha256:..."   # pinned by digest
platform = "linux/amd64"
# runtime = "podman"   # optional; Docker is the default
```

The runtime pulls a missing image the first time a call needs it, so a pipeline whose
rules all run in containers is easy to install: you need necroflow and a working
Docker or Podman, not the tools themselves.

Changing the image gives new node folders, as any argument does. See
[Container execution](docs/rules.md#container-execution).

## Main features and comparison with other pipeline frameworks

Compact overview of the current software surface, see [Features](docs/features.md).

For agents writing or operating pipelines, start with the
[usage skill](src/necroflow/skills/use-necroflow/SKILL.md): one complete example,
inspection commands, and common mistakes. Every installation includes it:
`necroflow guide`. Framework contributors start with [AGENTS.md](AGENTS.md).

See [COMPARISON.md](comparisons/COMPARISON.md) for a detailed comparison with Snakemake, Nextflow, Luigi, CWL/WDL, and Prefect/Airflow across 20 axes.

See [COMPARISON_PYDRA.md](comparisons/COMPARISON_PYDRA.md) for a feature comparison with Pydra
and a [runnable Pydra port](examples/pydra_canonical/) of the canonical test pipeline
(`make pydra-example`, `make pydra-test`).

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

Start with the canonical workflow in [examples/canonical](examples/canonical/), or copy it with `necroflow init my-workflow`.


## Manual

- [Features](docs/features.md)
- [Where outputs live](docs/outputs.md)
- [Caching](docs/caching.md)
- [Command-line interface](docs/cli.md)
- [Job TOML and parameter grids](docs/job-toml.md)
- [Config validation](docs/config-validation.md)
- [Rules and typed outputs](docs/rules.md)
- [Compact class columns: node declaration formatting](src/necroflow/skills/compact-cols/SKILL.md)
- [Command-call lifecycle and pipeline internals](docs/rule-call-lifecycle.md)
- [Generated config files](docs/generated-config-files.md)
- [Executor, classification, scheduling, and cleanup](docs/executor.md)
- [Scheduler internals](docs/schedulers.md)
- [Manuscript argument conspect](docs/paper-arguments.md)
- [Release checklist](docs/release.md)
- [Development](docs/development.md)
- [Doctor preflight checks](docs/doctor.md)

