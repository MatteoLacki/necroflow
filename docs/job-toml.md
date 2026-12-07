# Job TOML and Parameter Grids

[Previous: Command-Line Interface](cli.md) | [README](../README.md) | [Next: Config Validation](config-validation.md)

## Job TOML format

```toml
# required — path resolved from the directory where necroflow is invoked
".pipeline" = "path/to/factory.py:function_name"

# optional — Pipeline labels to request (defaults to all sink labels)
".requests" = ["counts", "dataset/qc"]

# user config — passed as the second workflow argument after Pipeline
ref    = "hg38"
sample = "NA12878"
```

Keys starting with `.` are necroflow metadata and are stripped before the dict
reaches the workflow. User config can freely use names such as `pipeline` or `request`.
The loaded callable must have the shape `build_workflow(P: Pipeline, config: dict) ->
None`. Necroflow constructs `P` with `--nodes-dir` and `--shellpath` before
invoking the workflow. Fingerprinting is framework-owned; `.fingerprint` is
rejected rather than forwarded.

`.requests` must be an array of strings. Each string is an exact Pipeline label;
labels may be canonical relative POSIX paths such as `dataset/qc`. The visible
result is then nested at `results/<job>/latest/dataset/qc/<filename>`.

Job names must be unique within one CLI invocation. Two files such as
`sample_a/job.toml` and `sample_b/job.toml` both produce the name `job` and are
rejected before execution. The error names both source files; rename one job
TOML file to give it a distinct name. Existing results from an earlier invocation
may still be replaced when rerunning a job.

## Parameter grids

Any TOML key ending in `__grid` is expanded into a Cartesian product of all
combinations. Result-folder labels are derived deterministically from nested
parameter paths and their concrete values.

```toml
".pipeline"   = "factory.py:factory"
ref__grid     = ["hg38", "mm10"]
aligner__grid = ["bwa", "bowtie2"]
```

By default this produces four pipelines with short, deduplicated labels:
`experiment__hg38__bwa`, `experiment__hg38__bowtie2`, `experiment__mm10__bwa`,
`experiment__mm10__bowtie2`. A parameter's value is written bare, without its
key, whenever that value set cannot be confused with any other grid parameter's;
otherwise the shortened key name is kept as a `key=value` prefix to disambiguate.
Two nested parameter paths that shorten to the same trailing key name (e.g.
`model.width__grid` and `optim.width__grid`) are rejected rather than silently
colliding.

Expanded configuration names must also be unique. If grid values or `__label`
markers produce the same result name after sanitization, the CLI reports the job
file and both configuration numbers before execution. Change those values or
markers to give each configuration a distinct name.

Pass `--long-names` to use full nested parameter paths instead:
`experiment__ref+hg38__aligner+bwa`, `experiment__ref+hg38__aligner+bowtie2`, etc.
Grid expansion also applies to `pipeline` itself, so a single job TOML can fan
out across different workflow functions.

[Previous: Command-Line Interface](cli.md) | [README](../README.md) | [Next: Config Validation](config-validation.md)
