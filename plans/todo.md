# TODO

## Execution reporting

- [x] Report elapsed workflow wall time separately from summed rule-call durations.
  `execution.toml` currently labels the sum as `total_duration_seconds`, but calls
  can run in parallel, so this is not elapsed workflow time. Measure wall time
  explicitly and name the cumulative duration clearly. Verify with overlapping
  calls so parallel runtime is not counted twice as wall time.

## Command timeouts

- [ ] Add `necroflow run --wrap [RULE] PREFIX`, meant for local development.
  It wraps realized shell commands at launch, as `PREFIX <shell> -c '<command>'`,
  e.g. `--wrap align 'timeout 600'`. Wrapping, not prepending, so pipes, `&&` and
  redirects in templates fall under the prefix as a whole.
  - Repeatable, but at most once per rule name: a second `--wrap` for the same
    rule is an error.
  - Bare form `--wrap PREFIX` applies to every rule. Open: does a rule-specific
    `--wrap` replace the bare one, or nest inside it?
  - Applied outside the recipe, so adding or removing a wrap never reruns a call
    (unlike editing the template). Log the wrapped command in `job.log`.
  - Free kill semantics: GNU `timeout` signals its whole process group, so
    grandchildren of the shell die too (not with `--foreground`, and BusyBox may
    differ).
  - Docker rules: wrapping the host's `docker run` leaves the container running.
    Either skip them with a warning, or wrap inside the container (the image must
    provide `timeout`).
  - Python materializers have no command: ignore, or reject a named wrap.
  - Check first: how necroflow stops running commands on Ctrl-C. `timeout` moves
    the command into its own process group, so the terminal's SIGINT may no longer
    reach it.
  - Touch points: `runners.run_call` (launch), `cli._add_run_options` (flag),
    passing through `run()` to the runner. Unknown rule names should fail before
    execution.

## Crash durability

- [ ] Make the commit record durable across power loss or a kernel crash.
  A crashed necroflow process is already safe: `dependencies.toml` is written last,
  and a partial `dependencies.toml` (the commit record) or stored-hash file
  leads to a rerun or a rehash. Without `fsync`, though, the kernel may persist
  `dependencies.toml` before the outputs or hashes (ext4 can leave
  zero-length files). That leaves a truncated output trusted by its own call,
  because only existence is checked. Fix: one atomic-write helper (temp file,
  `fsync`, `os.replace`) for `write_dependencies` and
  `OutputHashes._store`. Also `fsync` each output and the call folder in
  `Execution._commit` before writing `dependencies.toml`. Watch the cost on NFS and
  Lustre. Tests can only check the write order.

## GitHub Actions follow-up plan

1. [ ] Add a packaging validation job on Ubuntu with Python 3.14.
   - Build the source distribution and wheel with `uv build`.
   - Validate both artifacts with `twine check dist/*`.
   - Install the wheel into a clean virtual environment.
   - Smoke-test `necroflow --help` and `necroflow-config-set --help`.
   - Run `necroflow init` and verify the packaged canonical example works.

2. [x] Add a formatting job, run once rather than in every test-matrix job.
   - Run `black --check src tests examples` with Python 3.15.

3. [x] Resolve lower-version support coverage.
   - CI covers Python 3.11 through 3.15, matching `requires-python = ">=3.11"`.
     (3.10 support was dropped along with the `exceptiongroup` backport once
     `ExceptionGroup` became available as a plain builtin on the supported range.)

4. [x] Add a coverage regression threshold.
   - CI runs `--cov-fail-under=90` (coverage was 96% when added); local runs are unaffected.

5. [x] Add GitHub Actions workflow linting.
   - Run `actionlint` against `.github/workflows/*.yml`.

6. [ ] Add dependency and security maintenance.
   - [x] Configure Dependabot for Python dependencies and GitHub Actions.
   - Evaluate adding CodeQL scanning as a lower-priority follow-up.

7. [ ] Add and document a tag-based GitHub release flow.
   - Keep the package version in `src/necroflow/__init__.py` aligned with release tags.
   - Run tests and `make check-dist` before tagging.
   - Create version tags with `make tag-release TAG=vX.Y.Z` and push them with `git push origin vX.Y.Z`.
   - Configure GitHub Actions to run the release checks for tags matching `v*`.
   - Publish the tag as a GitHub Release with generated notes, for example `gh release create vX.Y.Z --verify-tag --generate-notes --title "vX.Y.Z"`.
   - Consider attaching the checked source distribution and wheel to the GitHub Release and using trusted publishing for PyPI.
