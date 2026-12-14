# Orchestrator image for the two-pass Sage recalibration example (necroflowpaper's
# Example S2). It holds only Necroflow and the Docker CLI: Necroflow runs in here and
# launches each containerised rule as a *sibling* container through the host's Docker
# socket (mounted by docker-compose.yml). Sage runs in upstream's own published image
# and the Python helpers in Dockerfile.helpers' image, both selected by digest in
# jobs/*/job.toml's [images.*] tables. See README.md for the architecture.
#
# Build context is the necroflow/ repo root (`make sage-image`, or docker-compose.yml's
# `context: ../..`): Necroflow is installed from this checkout, not PyPI, because the
# example's `spectra: MzMlSpectra | MgfSpectra` union input needs a RuleCall.resolve()
# fix that isn't in a released version yet.

FROM docker:29-cli@sha256:7033d6e9290fd5ef08d3844decb87257ec87670a62865d5be57f8fa10bbb3a08 AS docker-cli

FROM python:3.12-slim@sha256:dddfd7e07f9d15aeeca61529320492139d21cac7f0070c00609243e51e4e0016

LABEL org.opencontainers.image.source="https://github.com/MatteoLacki/necroflow"
LABEL org.opencontainers.image.description="Necroflow orchestrator for the sage_recal example"

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

COPY pyproject.toml README.md /tmp/necroflow-src/
COPY src/ /tmp/necroflow-src/src/
RUN pip install --no-cache-dir /tmp/necroflow-src && rm -rf /tmp/necroflow-src

ENTRYPOINT ["necroflow"]
