# Where Outputs Live

[Previous: Features](features.md) | [README](../README.md) | [Next: Caching](caching.md)

`DAG("some-dir")` writes the real lineage-addressed node outputs directly under that directory. The CLI defaults to a split layout: hashed node outputs under `nodes/`, plus one user-facing subfolder per job/grid combo under `results/`. That subfolder is
named after the job config file. For example, this one, using
[parameter grids](job-toml.md#parameter-grids):

```toml
# experiment.toml
".pipeline" = "pipeline.py:rna_pipeline"
ref__grid = ["hg38", "mm10"]
aligner__grid = ["bwa", "bowtie2"]
```

gives:

```
nodes/
  {rule}/{provenance_hash}/{file}  ← canonical node outputs

results/
  experiment__hg38__bwa/
    2026-12-05T06-02-35Z/          ← one snapshot per publication, named by UTC time
      {node_name}/{file}           ← copies of requested node outputs only
      manifest.toml                ← paths, origin node keys, and content hashes
      execution.toml               ← per-job rule-call summary and timings
      experiment__hg38__bwa.toml   ← the job's final config, ready to rerun
    2026-12-07T05-30-12Z/          ← a later run whose outputs differed
      ...
  experiment__hg38__bowtie2/
    ...
```

Each run that publishes different outputs adds a snapshot; earlier snapshots
are never touched, so a rerun after an edit cannot overwrite the results you
had. A run whose outputs match the newest snapshot's manifest (same labels,
origins, and content hashes) adds no snapshot; its `execution.toml` and
`<job>.toml` replace the newest snapshot's. Snapshots are never deleted automatically: remove old ones
with `rm -r` like anything else. A name already taken within the same second
gets a `-2`, `-3`, … suffix, for example `2026-12-07T05-30-12Z`, then
`2026-12-07T05-30-12Z-2`, then `2026-12-07T05-30-12Z-3`. The newest snapshot is
the one with the latest name; `ls` lists them oldest first up to the ninth
suffix in one second. `necroflow outputs` cannot know a future snapshot's name,
so it shows a literal `<datetime>` in its place.

`<job>.toml` is the job as it ran: the job TOML after `--patch` files, its
config-table row, `--config` settings, and grid expansion, with `.pipeline` and
`.requests` set to the values used, `--pipeline` and `--request` included. It
has no grids, so its file name is the job name, and running it from the project
folder rebuilds the same job into the same `results/<job>/` folder:

```bash
necroflow run results/experiment__hg38__bwa/2026-12-05T06-02-35Z/experiment__hg38__bwa.toml
```

Paths in it are kept as written, since necroflow resolves them from the folder
it runs in, not from the job file. It records configuration, not code: rerunning
it later uses the pipeline code as it is then, which git keeps track of. Jobs
cannot be named `manifest` or `execution`, whose `.toml` the snapshot already
holds.

Results published before snapshots existed (directly in the job folder, listed
by a `manifest.toml` there) are deleted on the first publication of a snapshot;
other files in the job folder are left alone.

Grid combo labels default to a short, deduplicated form (`--long-names` restores
full nested parameter paths like `experiment__ref+hg38__aligner+bwa`); see
[Job TOML and Parameter Grids](job-toml.md).

Only the **requested** outputs (defaults to pipeline sinks) are copied —
intermediate ancestors are excluded. On Linux, Necroflow uses GNU
`cp -R -P --preserve=links,timestamps --reflink=auto`; on macOS it uses
`cp -a -c`. Both opportunistically
create copy-on-write clones and fall back to physical copying when cloning is
unavailable.

A snapshot appears only once all its results have been copied. If copying fails,
no snapshot is added, the error names the result that
failed, and the next run retries.

```text
results/experiment__hg38__bwa/2026-12-07T05-30-12Z/counts/counts.txt
```

Each snapshot's `manifest.toml` identifies every result and its canonical source:

```toml
[outputs.counts]
path = "counts/counts.txt"
origin_node_key = "count/<provenance_hash>/counts.txt"
content_hash = "blake3:<64 lowercase hexadecimal characters>"
```

The key (`counts`) matches `P.counts = count(...)` in the workflow function.

See `examples/necroalchemy_grid.toml` and `examples/necroalchemy_factory.py`
for a runnable example.

[Previous: Features](features.md) | [README](../README.md) | [Next: Caching](caching.md)
