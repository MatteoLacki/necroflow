#!/bin/bash
# Run the two-pass Sage recalibration example against one job folder.
#
# Usage: ./run.sh jobs/q99536_example          (bundled example)
#        ./run.sh jobs/<your_job_name>          (your own data -- see README.md)
#
# Necroflow runs in the orchestrator container and starts Sage and the helpers as
# sibling containers through /var/run/docker.sock (see docker-compose.yml).
set -euo pipefail

usage() {
    echo "Usage: $0 jobs/<job_name>"
    echo "  e.g.: $0 jobs/q99536_example"
    exit 1
}

[ $# -eq 1 ] || usage
cd "$(dirname "$0")"
JOB_DIR="$1"
JOB_TOML="$JOB_DIR/job.toml"

if [ ! -f "$JOB_TOML" ]; then
    echo "error: $JOB_TOML not found (expected spectra, fasta and job.toml in $JOB_DIR)"
    exit 1
fi

SOCKET=/var/run/docker.sock
if [ ! -S "$SOCKET" ]; then
    echo "error: $SOCKET not found; this example needs a Linux Docker daemon socket there"
    exit 1
fi

EXAMPLE_DIR="$(pwd -P)"
DOCKER_GID="$(stat -c %g "$SOCKET")"
export EXAMPLE_DIR DOCKER_GID

docker compose run -u "$(id -u):$(id -g)" --rm sage_recal \
    "$JOB_TOML" --nodes-dir "$JOB_DIR/outputs" --results-dir "$JOB_DIR/outputs"
