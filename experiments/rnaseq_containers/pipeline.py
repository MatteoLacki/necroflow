"""Host Python port of the pinned nextflow-io/rnaseq-nf workflow."""

from necroflow import shell

import json
import re
import shlex
import shutil
import time
import tomllib
from dataclasses import asdict
from pathlib import Path

from necroflow import DAG, Container, Node, Pipeline, command, outputs, workflow

ROOT = Path(__file__).resolve().parent


def load_job(root=ROOT):
    """Return image pins and shared container settings from the job TOML."""
    return tomllib.loads((root / "job.toml").read_text())


class Read1(Node):
    filename = "reads_1.fq"


class Read2(Node):
    filename = "reads_2.fq"


class Reference(Node):
    filename = "reference.fa"


class Index(Node):
    filename = "index"


class ReportInput(Node):
    filename = None


class FastQC(ReportInput):
    filename = "fastqc"


class Quant(ReportInput):
    filename = "quant"


class Report(Node):
    filename = "report"


class ReportConfig(Node):
    filename = "multiqc_config"


@command
def read1(path: str):
    reads = outputs(Read1)
    shell("ln -s -- {path} {reads}")
    return reads


@command
def read2(path: str):
    reads = outputs(Read2)
    shell("ln -s -- {path} {reads}")
    return reads


@command
def reference(path: str):
    fasta = outputs(Reference)
    shell("ln -s -- {path} {fasta}")
    return fasta


@command
def report_config(path: str):
    config = outputs(ReportConfig)
    shell("ln -s -- {path} {config}")
    return config


@command(threads=1, ram="2Gi")
def index(fasta: Reference, env: Container):
    index = outputs(Index)
    shell("{env}:salmon index --threads {threads} -t {fasta} -i {index}")
    return index


@command(threads=1, ram="2Gi")
def fastqc(r1: Read1, r2: Read2, sample: str, env: Container):
    qc = outputs(FastQC)
    first, second = f"{sample}_1.fq", f"{sample}_2.fq"
    shell(
        "{env}:"
        + "\n".join(
            [
                "set -eu",
                f"ln -sf {{r1}} {shlex.quote(first)}",
                f"ln -sf {{r2}} {shlex.quote(second)}",
                "mkdir -p {qc}",
                f"fastqc -o {{qc}} -f fastq -q {shlex.quote(first)} {shlex.quote(second)}",
            ]
        )
    )
    return qc


@command(threads=1, ram="2Gi")
def quantify(index: Index, r1: Read1, r2: Read2, sample: str, env: Container):
    quant = outputs(Quant)
    shell(
        "{env}:salmon quant --threads {threads} --libType=U "
        "-i {index} -1 {r1} -2 {r2} -o {quant}"
    )
    return quant


@command(threads=1, ram="2Gi")
def multiqc(
    reports: tuple[ReportInput, ...],
    config: ReportConfig,
    samples: tuple[str, ...],
    env: Container,
):
    report = outputs(Report)
    commands = ["set -eu"]
    staged = []
    for sample, qc, quant in zip(samples, reports[::2], reports[1::2], strict=True):
        for label, node in [(f"fastqc_{sample}_logs", qc), (f"quant_{sample}", quant)]:
            commands.append(f"ln -sfn {node.quoted_path()} {shlex.quote(label)}")
            staged.append(shlex.quote(label))
    commands += [
        "cp {config}/* .",
        'echo "custom_logo: $PWD/nextflow_logo.png" >> multiqc_config.yaml',
        f"multiqc --force -n multiqc_report.html -o {{report}} {' '.join(staged)}",
    ]
    shell("{env}:" + "\n".join(commands))
    return report


@workflow
def rnaseq_workflow(p: Pipeline, root, job):
    """Discover pairs using Python and share a single canonical index."""
    data = root / "data" / "short"
    docker = job["docker"]
    env = lambda tool: {
        "env": Container(
            job["images"][tool]["image"],
            platform=docker["platform"],
            run_args=docker["run_args"],
        )
    }
    fasta = reference(path=str(data / "reference.fa"))
    shared_index = index(fasta, **env("salmon"))
    reports, samples, selected = [], [], {}
    for path in sorted(data.glob("*_1.fq")):
        sample = path.name.removesuffix("_1.fq")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", sample):
            raise ValueError(f"Unsafe sample name: {sample!r}")
        mate = path.with_name(f"{sample}_2.fq")
        if not mate.is_file():
            raise ValueError(f"Missing mate: {mate}")
        a, b = read1(path=str(path)), read2(path=str(mate))
        qc = fastqc(a, b, sample=sample, **env("fastqc"))
        quant = quantify(shared_index, a, b, sample=sample, **env("salmon"))
        for label, node in [(f"fastqc/{sample}", qc), (f"quant/{sample}", quant)]:
            p[label] = node
            selected[label] = node
        samples.append(sample)
        reports.extend([qc, quant])
    if not samples:
        raise ValueError(f"No paired reads in {data}")
    config = report_config(path=str(root / "downloads" / "upstream" / "multiqc"))
    p.report = multiqc(tuple(reports), config, samples=tuple(samples), **env("multiqc"))
    selected["multiqc"] = p.report
    return selected


def build(root=ROOT, job=None):
    job = load_job() if job is None else job
    dag = DAG(root / "work" / "necroflow" / "nodes")
    p = Pipeline(dag)
    selected = rnaseq_workflow(p, root, job)
    p.finish()
    dag.require(selected.values())
    return dag, selected


def main():
    start = time.monotonic()
    dag, selected = build()
    report = dag.run(resource_caps={"threads": 2, "ram": 4 * 1024**3})
    destination = ROOT / "results" / "necroflow"
    destination.mkdir(parents=True, exist_ok=True)
    for name, node in selected.items():
        target = destination / name
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(node.path, target)
    evidence = ROOT / "reports"
    evidence.mkdir(exist_ok=True)
    payload = {
        "elapsed_seconds": time.monotonic() - start,
        "calls": [asdict(event) for event in report.values()],
    }
    (evidence / "necroflow.json").write_text(json.dumps(payload, indent=2) + "\n")
    print(
        f"Necroflow: {sum(not e.cached for e in report.values())} executed, "
        f"{sum(e.cached for e in report.values())} cached; {payload['elapsed_seconds']:.2f}s"
    )
