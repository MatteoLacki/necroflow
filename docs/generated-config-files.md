# Generated Config Files

[Previous: Command-Call Lifecycle](rule-call-lifecycle.md) | [README](../README.md) | [Next: Executor, Classification, Scheduling, and Cleanup](executor.md)

Tool-specific config can live in necroflow in two useful ways.

First, keep large tool configs inside the main job TOML as ordinary tables. This
is useful when the job TOML is the run contract: one file contains the workflow, sample-specific parameters, tool settings, and
optional grid axes. The settings then participate naturally in necroflow fingerprints because the
workflow serializes the table into a normal rule input.

Second, keep tool configs as separate files and put only their paths in the job
TOML. This is the Snakemake-style layout: each tool can own its native config
file, while necroflow records the path as part of the job config and passes it to
the relevant rule. Use this when the config is maintained outside necroflow, is
shared by many workflows, or is already the format expected by the tool.

## External config files

A separate config file can be passed as a normal string parameter when that is
all the downstream command needs:

```python
from necroflow import workflow

@command
def run_sage(spectra: Mzml, sage_config_path: str):
    sage_out = outputs(SageOut)
    shell('sage --config {sage_config_path} --mzml {spectra} --out {sage_out}')
    return sage_out
@workflow
def pipeline(P: Pipeline, config: dict) -> None:
    P.sage_out = run_sage(
        P.spectra, sage_config_path=config["sage_config"]
    )
```

```toml
sage_config = "configs/sage.json"
```

This is closest to the Snakemake convention: each tool can keep its own native
config file, and the main job TOML records which file to use. In this form,
necroflow fingerprints the path string, not the file contents, so changing the
file in place does not automatically change the downstream node key.

When the external config should be a typed artifact in the DAG, add an import or
copy rule and pass the resulting node downstream:

```python
from necroflow import Node, Pipeline, command, outputs, workflow

class SageConfig(Node):
    filename = "sage.json"

class SageOut(Node):
    filename = "results.sage.tsv"
@command
def import_sage_config(path: str):
    sage_config = outputs(SageConfig)
    shell('cp {path} {sage_config}')
    return sage_config
@command
def run_sage(spectra: Mzml, sage_config: SageConfig):
    sage_out = outputs(SageOut)
    shell('sage --config {sage_config} --mzml {spectra} --out {sage_out}')
    return sage_out
@workflow
def pipeline(P: Pipeline, config: dict) -> None:
    P.sage_config = import_sage_config(path=config["sage_config"])
    P.sage_out = run_sage(P.spectra, P.sage_config)
```

This keeps the config as a normal upstream artifact, but the copy is a snapshot:
later edits to the source file go unnoticed. If they should rerun downstream work,
use `symlink(SageConfig, config["sage_config"])` instead of the copy rule; see
[external dataset ingestion](caching.md#external-dataset-ingestion).

## Generated config files

For tools that normally consume a large config file, but whose settings belong in
the main job TOML, call `nf.text_file(Type, text)` directly in the workflow with serialized config
text. The text is written directly by Python, so it
avoids shell quoting problems and command-line length limits from patterns such
as `printf {config}`.

```python
import json
import necroflow as nf

class SageConfig(nf.Node):
    filename = "sage.json"

@nf.command
def run_sage(spectra: SageInputStaged, fasta: Fasta, sage_config: SageConfig):
    outdir = nf.outputs(SageRawOutdir)
    run_info = nf.outputs(SageRunInfo)
    nf.shell("necromerge2-run-sage {spectra} {fasta} {outdir} {run_info} --config {sage_config}")
    return outdir, run_info
```

A job TOML table can then be passed through as ordinary workflow config:

```toml
[sage]
deisotope = true
min_peaks = 15
```

```python
P.sage_config = nf.text_file(
    SageConfig, json.dumps(config["sage"], sort_keys=True, indent=2) + "\n"
)
P.sage_out, P.run_info = run_sage(P.spectra, P.fasta, P.sage_config)
```

`text_file(Type, text, *, encoding="utf-8", pipeline=None)` returns a typed,
normal cached Node. Like `symlink`, it uses the active workflow or an explicit
`pipeline=P`. The Node subclass supplies the filename. Serialization stays explicit;
no file is written until execution. Repeated equivalent calls deduplicate regardless
of labels or call sites.

The old `@text_file` decorator is removed: retain the Node subclass, delete the
writer declaration, and replace `write_config(text=value)` with
`nf.text_file(Config, value)`. Generated rule names change to `text_file_<TypeName>`,
so migrating old declarations changes cache paths.
`text_file_rule(name, output, input_name="text")` remains available for explicitly
named rules.
The text value enters the provenance hash as an argument, and the built-in writer
identity (`necroflow.text_file/v1`) is recorded as the recipe in place of shell
command text.

## Updating one config from another

When a downstream tool needs a normal config file with one field filled from an
upstream result, keep that dependency as a file dependency and use the packaged
helper tool to perform the open-update-save step:

```bash
necroflow-config-set template.toml updated.toml \
  --target sage.precursor_tolerance \
  --source derived.toml \
  --source-field calibration.precursor_tolerance
```

The command copies `template.toml`, reads `calibration.precursor_tolerance` from
`derived.toml`, writes that value to `sage.precursor_tolerance`, and saves the
result as `updated.toml`. JSON uses the same interface:

```bash
necroflow-config-set template.json updated.json \
  --target sage.precursor_tolerance \
  --source derived.json \
  --source-field calibration.precursor_tolerance
```

The output extension must match the copied input extension, so TOML stays TOML
and JSON stays JSON. Source and target fields use dotted paths. Missing target
tables are created; missing source fields are errors. This keeps dynamic values
inside ordinary rule inputs and outputs instead of interleaving Python DAG
construction with execution.

[Previous: Command-Call Lifecycle](rule-call-lifecycle.md) | [README](../README.md) | [Next: Executor, Classification, Scheduling, and Cleanup](executor.md)
