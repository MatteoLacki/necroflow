EXAMPLE_OUTDIR = examples/output
PDB_EXAMPLE_RAW = build/pdb-example/raw.txt
PDB_EXAMPLE_TRACE = build/pdb-example/trace.txt
PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest
PYRIGHT ?= .venv/bin/pyright
TWINE ?= .venv/bin/twine
DIST_FILES = dist/*
SAGE_RECAL_DIR = examples/sage_recal
SAGE_IMAGE ?= necroflow-sage-recal:local
SAGE_HELPERS_IMAGE ?= necroflow-sage-helpers:local
SAGE_REGISTRY ?= ghcr.io/matteolacki
SAGE_UPSTREAM_IMAGE = ghcr.io/lazear/sage:v0.14.7@sha256:0fe4da131b2eaf84dfb39b976f415a58d22e81ea7b1ac2f7a3a2916e1b78f302
SAGE_IMAGE_ARCHIVE = dist/necroflow-sage-recal-images.tar.gz
PYDRA_EXAMPLE_DIR = examples/pydra_canonical
PYDRA_VENV = $(PYDRA_EXAMPLE_DIR)/.venv
PYDRA_PYTHON_VERSION ?= 3.12
PYDRA_PYTHON = $(PYDRA_VENV)/bin/python
PYDRA_BUILD_DIR ?= build/pydra-canonical
VERSION_GOALS = release_pypi release_test_pypi bump-version tag-release
POSITIONAL_VERSION = $(if $(filter $(VERSION_GOALS),$(MAKECMDGOALS)),$(firstword $(filter-out $(VERSION_GOALS),$(MAKECMDGOALS))))
REQUESTED_VERSION = $(if $(VERSION),$(VERSION),$(POSITIONAL_VERSION))
CURRENT_VERSION = $(shell PYTHONPATH=src $(PYTHON) -c 'import necroflow; print(necroflow.__version__)')
RELEASE_VERSION = $(if $(REQUESTED_VERSION),$(REQUESTED_VERSION),$(CURRENT_VERSION))
TAG ?= v$(RELEASE_VERSION)

.PHONY: all venv test typecheck example pdb-example clean-example clean-dist bump-version maybe-bump-version build check-dist upload_test_pypi upload_pypi release_test_pypi release_pypi tag-release sage-image sage-image-archive sage-helpers-image sage-images-push
.PHONY: pydra-venv pydra-compile pydra-example pydra-splitter-example pydra-test
.PHONY: preview-readme

all: venv

venv: .venv/bin/pytest

.venv/bin/pytest:
	uv venv .venv --python 3.14
	uv pip install --python .venv/bin/python -e ".[dev]"

$(PYRIGHT): pyproject.toml
	uv venv --allow-existing .venv --python 3.14
	uv pip install --python .venv/bin/python -e ".[dev]"

typecheck: $(PYRIGHT)
	$(PYRIGHT) --pythonversion 3.11 tests/typing/rule_dsl.py examples/canonical/pipeline.py examples/sage_recal/pipeline.py

example:
	$(PYTHON) -m necroflow.cli --nodes-dir $(EXAMPLE_OUTDIR) --results-dir $(EXAMPLE_OUTDIR) examples/necroalchemy_job.toml

# Pydra stays isolated from the main Python 3.14 development environment.
pydra-venv: $(PYDRA_VENV)/.requirements-installed

$(PYDRA_VENV)/.requirements-installed: $(PYDRA_EXAMPLE_DIR)/requirements.txt
	uv venv --allow-existing $(PYDRA_VENV) --python $(PYDRA_PYTHON_VERSION)
	uv pip install --python $(PYDRA_PYTHON) -r $<
	touch $@

pydra-compile: pydra-venv
	$(PYDRA_PYTHON) -m compileall -q $(PYDRA_EXAMPLE_DIR)/pipeline.py $(PYDRA_EXAMPLE_DIR)/splitter_example.py $(PYDRA_EXAMPLE_DIR)/tests

pydra-example: pydra-compile
	$(PYDRA_PYTHON) $(PYDRA_EXAMPLE_DIR)/pipeline.py \
		--cache-dir $(PYDRA_BUILD_DIR)/cache --output-dir $(PYDRA_BUILD_DIR)/results \
		--worker cf --n-procs 2

pydra-splitter-example: pydra-compile
	$(PYDRA_PYTHON) $(PYDRA_EXAMPLE_DIR)/splitter_example.py \
		--cache-dir $(PYDRA_BUILD_DIR)/splitters-cache --worker cf --n-procs 2

# Explicit config avoids the main suite's coverage/xdist plugin requirements.
# Necroflow is installed here only for the cross-engine parity test.
pydra-test: pydra-compile
	uv pip install --python $(PYDRA_PYTHON) -e .
	$(PYDRA_PYTHON) -m pytest -c $(PYDRA_EXAMPLE_DIR)/pytest.ini $(PYDRA_EXAMPLE_DIR)/tests -q

# Run a normal example under scripted pdb breakpoints and retain a concise trace.
pdb-example: venv
	rm -rf build/pdb-example/work
	mkdir -p build/pdb-example/work
	cd build/pdb-example/work && \
		PYTHONUNBUFFERED=1 $(abspath $(PYTHON)) -m pdb \
		$(abspath examples/local_variables.py) \
		< $(abspath examples/local_variables.pdb) \
		> $(abspath $(PDB_EXAMPLE_RAW)) 2>&1
	sed -n "/=== DAG and Pipeline declaration ===/,/The program finished/p" $(PDB_EXAMPLE_RAW) | \
		sed -e "s/^'\(===.*===\)'$$/\1/" \
		-e '/^> \//d' -e '/^-> /d' -e '/^\[EOF\]$$/d' \
		-e '/The program finished/d' > $(PDB_EXAMPLE_TRACE)
	@cat $(PDB_EXAMPLE_TRACE)
	@echo "Trace written to $(PDB_EXAMPLE_TRACE)"

# View README.md in the browser as GitHub renders it. Needs gh, logged in (`gh auth login`).
preview-readme:
	gh extension list | grep -q gh-markdown-preview || gh extension install yusukebe/gh-markdown-preview
	gh markdown-preview README.md

clean-example:
	rm -rf $(EXAMPLE_OUTDIR)

sage-helpers-image:
	docker build -f $(SAGE_RECAL_DIR)/Dockerfile.helpers -t $(SAGE_HELPERS_IMAGE) .

# Orchestrator image for examples/sage_recal: Necroflow + Docker CLI only. Sage and the
# helpers run in their own digest-pinned images (see the example's README.md).
sage-image:
	docker build -f $(SAGE_RECAL_DIR)/Dockerfile -t $(SAGE_IMAGE) .

# Pushes both example images to $(SAGE_REGISTRY) (needs `docker login ghcr.io` with a
# token carrying write:packages) and prints the helpers digest for jobs/*/job.toml.
sage-images-push: sage-image sage-helpers-image
	docker tag $(SAGE_HELPERS_IMAGE) $(SAGE_REGISTRY)/necroflow-sage-helpers:latest
	docker tag $(SAGE_IMAGE) $(SAGE_REGISTRY)/necroflow-sage-recal:latest
	docker push $(SAGE_REGISTRY)/necroflow-sage-helpers:latest
	docker push $(SAGE_REGISTRY)/necroflow-sage-recal:latest
	@echo "helpers image for jobs/*/job.toml [images.helpers]:"
	@docker image inspect --format '{{join .RepoDigests "\n"}}' \
		$(SAGE_REGISTRY)/necroflow-sage-helpers:latest | grep '^$(SAGE_REGISTRY)/'

# Archives the example's three images (ours plus upstream Sage) for Zenodo, checksum
# alongside: durable against registries or upstream images later disappearing.
sage-image-archive: sage-image sage-helpers-image
	mkdir -p dist
	docker pull --platform linux/amd64 $(SAGE_UPSTREAM_IMAGE)
	docker save $(SAGE_IMAGE) $(SAGE_HELPERS_IMAGE) $(SAGE_UPSTREAM_IMAGE) | gzip > $(SAGE_IMAGE_ARCHIVE)
	sha256sum $(SAGE_IMAGE_ARCHIVE) > $(SAGE_IMAGE_ARCHIVE).sha256

test: venv
	$(PYTEST) -q

clean-dist:
	rm -rf dist build src/necroflow.egg-info

bump-version:
	@test -n "$(REQUESTED_VERSION)" || (echo "usage: make bump-version VERSION=X.Y.Z or make bump-version X.Y.Z" >&2; exit 2)
	$(PYTHON) -c "from pathlib import Path; import re, sys; version = sys.argv[1]; assert re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+([a-zA-Z0-9.-]+)?', version), f'invalid version: {version}'; path = Path('src/necroflow/__init__.py'); text = path.read_text(); new_text, count = re.subn(r'^__version__ = \"[^\"]+\"', f'__version__ = \"{version}\"', text, count=1, flags=re.M); assert count == 1, 'missing __version__ assignment'; path.write_text(new_text)" "$(REQUESTED_VERSION)"

maybe-bump-version:
	@if test -n "$(REQUESTED_VERSION)"; then $(MAKE) bump-version VERSION="$(REQUESTED_VERSION)"; fi

build: venv clean-dist
	$(PYTHON) -m build

check-dist: build
	$(TWINE) check $(DIST_FILES)

upload_test_pypi: check-dist
	$(TWINE) upload --repository testpypi $(DIST_FILES)

upload_pypi: check-dist
	$(TWINE) upload $(DIST_FILES)

release_test_pypi: maybe-bump-version
	$(MAKE) test
	$(MAKE) check-dist
	$(TWINE) upload --repository testpypi $(DIST_FILES)

release_pypi: maybe-bump-version
	$(MAKE) test
	$(MAKE) check-dist
	$(TWINE) upload $(DIST_FILES)

tag-release:
	git diff --quiet
	git diff --cached --quiet
	git tag $(TAG)

ifneq ($(POSITIONAL_VERSION),)
.PHONY: $(POSITIONAL_VERSION)
$(POSITIONAL_VERSION):
	@:
endif

ve_necroflow:
	python3 -m venv ve_necroflow
