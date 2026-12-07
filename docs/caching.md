# Caching

[Previous: Where Outputs Live](outputs.md) | [README](../README.md) | [Next: Command-Line Interface](cli.md)

Each call is addressed by one SHA-256 `provenance_hash`.
Its outputs live at

```
nodes/{rule}/{provenance_hash}/{file}
```

The hash covers what the call is asked to do, never how the rule does it:

- the rule name and location (`module.qualname` of a decorated function; built-in
  rules are located by their output Node type);
- every argument by position, defaults filled in, parameter names left out
  (arguments are renamed more often than reordered, so a rename keeps the folder);
- each parent by its `provenance_hash` and output position.

How the rule runs is its **recipe**: the unfilled template (or a built-in's
recipe identity), the parameter names in order, the shell path, and the
container policy of container-capable rules. The recipe is stored as text in
`.rip/dependencies.toml` and compared on the next run. A different recipe makes
the call STALE with reason `recipe_changed`: it reruns in its existing
provenance folder, and the log notes that the structure of the call changed,
listing each changed field. Its children rerun only if the rebuilt outputs'
content hashes differ.

The canonical rule-call key omits the filename; the canonical node key includes
it. `node.provenance_hash` and `node.relative_path` expose these values; the rule's
`location` attribute holds its location. Constraints and `repeat` remain excluded
from the hash.

Changing a default moves the calls that omit it to a new folder, and renaming a
rule or moving it to another module moves all its calls; old folders stay until
removed (see [Cleaning the node store](cli.md#cleaning-the-node-store)). Two
branches sharing one `nodes/` directory that define a rule differently write to
the same folders and may overwrite each other's results.

During path resolution, necroflow validates generated paths against the filesystem's `NAME_MAX` and `PATH_MAX` limits. If a rule name, filename, output directory, or complete generated path would exceed those limits, path resolution fails before execution starts.

Rules that may run in Docker (a `{env}:` template prefix, or an executable declaration with a
`Docker` input) add a `container_policy` version to their recipe. It is bumped
when framework-owned launch semantics change, which reruns those calls in place.
Host-only recipes carry no policy. `dependencies.toml` records the selected
input as `execution.container_input`; the Docker settings appear under `config`.
Removing a local Docker image invalidates nothing.

## Worked example: cached or not?

A two-call pipeline, and what every kind of change does to it. Each row below
is checked by a test in `tests/test_cache_scenarios.py`.

```python
@nf.command
def make_text(word: str):
    text = nf.outputs(Text)                 # text.txt
    nf.shell("echo {word} > {text}")
    return text

@nf.command
def upper(text: Text):
    up = nf.outputs(Upper)                  # upper.txt
    nf.shell("tr a-z A-Z < {text} > {up}")
    return up

P.text = make_text(P, word="hello")         # call A
P.up   = upper(P, P.text)                   # call B
```

**After the first run.** Both outputs were missing, so A ran, then B. On disk
(hashes shortened):

```text
nodes/make_text/<hashA>/text.txt            "hello"
                       .rip/text.txt.hash   blake3:aaa      ← hash of "hello"
                       .rip/text.txt.stat   s1              ← size, mtime, ctime, inode of text.txt
                       .rip/dependencies.toml  recipe "echo {word} > {text}"

nodes/upper/<hashB>/upper.txt               "HELLO"
                   .rip/upper.txt.hash / .stat
                   .rip/dependencies.toml   recipe "tr a-z A-Z < {text} > {up}"
                                            parents: text.txt, consumed_hash = blake3:aaa
```

- `<hashA>` comes from the rule name, its location and `word="hello"`.
- `<hashB>` comes from the rule name, its location and A's provenance hash.
- `consumed_hash` is B's note to itself: "I was built from a `text.txt` whose
  hash was `aaa`."

**The checks, in order.** The checks run for each call in turn, and the first
one that answers wins:

1. Is an output file missing? Then the call **runs**.
2. Is `dependencies.toml` missing? Then the last attempt never finished, and
   the call **runs**.
3. Does the recipe differ from the recorded one? Then the call **runs**.
4. For each parent, the call compares the parent's hash now with its
   `consumed_hash`. A different hash means the call **runs**. To get the
   parent's hash now, it first checks whether the parent's `.stat` still
   matches the file. If it does, the stored `.hash` is used and the file isn't
   read. If it doesn't, the file is read and hashed again.
5. Otherwise the call is **cached**.

**Every case, starting from the state after the first run:**

| You do this, then run | A (`make_text`) | B (`upper`) | Why |
|---|---|---|---|
| Nothing | cached | cached | A: files and record present, recipe same. B: `.stat` matches, so stored `aaa` is used, and `aaa == consumed aaa`. No file is read. |
| `touch text.txt` (same bytes, new mtime) | cached | cached | B: `.stat` no longer matches, so `text.txt` is hashed again, giving `aaa`, which is unchanged. The new `.stat` is saved, so the next run is free again. Cost: one hash. |
| Edit `text.txt` to "bye" | cached ⚠ | **runs** | B: `.stat` mismatch leads to a rehash, giving `bbb ≠ aaa` (`parent_content_changed`). B writes "BYE". A itself never checks its own bytes, so your edit stays. |
| Delete `upper.txt` | cached | **runs** | B: output missing. |
| Delete `text.txt` | **runs** | cached | A: output missing, so it runs and writes "hello" again, hash `aaa`. B waits for A (`parent_will_run`), then compares: `aaa == aaa`, so it stays cached. |
| Change `word="bye"` | **runs** (new folder) | **runs** (new folder) | A's arguments changed, so `<hashA'>` is new. B's parent changed, so `<hashB'>` is new. Both new folders are missing. The old "hello" folders stay on disk and are still valid if you go back to "hello". |
| Edit A's template to `echo {word}!` | **runs** in place | **runs** | A: `recipe_changed`, so it reruns in its old folder and writes "hello!", hash `ccc`. B: `ccc ≠ aaa`. |
| Edit A's template so it gives the same bytes (e.g. `printf '%s\n' {word}`) | **runs** in place | cached | A reruns, but the result is still `aaa`, so B keeps its cache. |
| Edit B's template | cached | **runs** in place | B: `recipe_changed`. |
| Comment, docstring or refactor that builds the same template | cached | cached | The recipe text is identical. |
| Rename B's parameter `text` → `src` | cached | **runs** in place | Same folder, because arguments count by position. But the recipe's parameter names changed, so B reruns. |
| Rename or move B's function (new name or module) | cached | **runs** (new folder) | The location is part of the provenance hash. |
| B crashes or fails halfway | cached | **runs** next time | B's `dependencies.toml` is deleted when it starts and is only written again on success, so it's missing (`incomplete_run`). |
| `--invalidate` A | **runs** | cached | Forced. A writes the same bytes `aaa`, so B stays cached. |
| `mv` the whole project elsewhere | cached | cached | Paths are stored relative to `nodes/` (`<nodes>/` in recipes). `mv` keeps the inode, so every `.stat` still matches. |
| `cp -r` the project elsewhere | cached | cached | New inodes mean every `.stat` mismatches, so each parent is hashed once more. The bytes are the same, so nothing reruns. |
| Switch hasher (`blake3` → `sha256`) | cached | **runs** | B's `consumed_hash` is tagged `blake3` (`consumed_hash_other_hasher`). Afterwards `text.txt` has a new `sha256` hash stored. |
| `explain` after editing `text.txt` | cached | undecided | `explain` may not read whole files, and `.stat` mismatches, so it can't tell (`parent_hash_unchecked`). A real run or `--dry-run` settles it. |

## Command work directories

Commands may use the built-in `{workdir}` placeholder to refer to the call's
provenance folder: `nodes/{rule}/{provenance_hash}` by default.

```python
@command
def compute(input: Input):
    result = outputs(Result)
    shell('dosomething --tmp {workdir}/scratch -o {result}')
    return result
```

The `{workdir}` directory is created before the command runs. Before each command attempt — including a replay into an existing directory, and each retry under `repeat` — necroflow deletes any of the call's declared outputs left over from a previous attempt or run, so a command never finds its own prior output already there. Other files written under `{workdir}` (e.g. scratch subdirectories) are untouched and kept by default, because the directory is part of the cached rule-call result. The name `workdir` is reserved for this built-in placeholder and cannot be used as an input or output name.

Declared inputs, config values, and outputs may be unused by a command; they
still participate in identity. Any static-template placeholder that does
appear must be a declared input/output, a command-visible constraint, or a
built-in placeholder such as `{workdir}`.

The provenance hash canonically supports ordinary scalar values,
paths, dates/times, sequences, string-keyed mappings, and sets. Unsupported
custom objects fail with a diagnostic identifying the config field.
Fingerprint policy is framework-owned; custom fingerprint providers and the
`.fingerprint` job key are not supported.

## Custom invalidation

A `Node` may define an optional `invalidator` callback next to `filename`. The callback receives the concrete `Node` and must return a stable string token. Necroflow stores that token under the node's `.rip/` metadata after a successful run and marks the node `STALE` if the token is missing or changes later.

```python
import hashlib
from pathlib import Path

def sha256_of_path(node):
    return hashlib.sha256(Path(node.config["path"]).read_bytes()).hexdigest()

class ToolBinary(Node):
    filename = "tool.ready"
    invalidator = sha256_of_path
```

Use this for external dependencies that should invalidate a cached node without becoming normal necroflow outputs, such as a binary, script, or selected source tree hash. Types without `invalidator` use the normal cache behavior. If the callback raises, execution fails fast instead of guessing whether the cache is valid.

Invalidators are evaluated when the owning RuleCall becomes classifiable. After success, necroflow recomputes and stores tokens for every declared output.

## Atomic cache policy

A RuleCall is the cache unit. Requesting any co-output activates, validates, hashes, retains, reports, and cleans every declared output together. Only requested Nodes are copied into visible `results/`.

After success, each consumer records `consumed_hash` for every parent Node in `dependencies.toml`; a missing or malformed one is stale. Rebuilding a call does not by itself rerun its descendants, whatever caused the rebuild: a descendant with no reason of its own to run waits until the parent settles, then compares the parent's new bytes with its recorded hash.

## Content hashers

Output bytes are hashed by a pluggable hasher: BLAKE3 by default, `sha256` built in, or a local class via `--hasher file.py:Class` (a `name` attribute plus `hash_path(path, threads) -> hex`). Every stored digest is tagged `<name>:<hex>`, so a digest is only ever compared with one made by the same hasher. After switching hashers, each consumer's old consumed hash counts as missing and the consumer reruns once; it cannot be mistaken for a match.

Hashing uses threads without oversubscribing: a call's outputs are hashed with that call's own `threads` resource, which it still holds while being completed; hashes taken while planning, before anything runs, and when copying results, after everything has finished, use the full `-c` cap; parents rehashed mid-run use only the threads no running call holds. BLAKE3 splits each file across those threads; `sha256` ignores them.

Current hashes use `.rip/{filename}.hash` as a fast path. The stored digest is trusted only while the output's stat signature (size, mtime, ctime, and inode of the output and every entry below it) equals the one recorded in `.rip/{filename}.stat`; otherwise current bytes are hashed. Hashes are memoized during one invocation. Real runs and dry runs, which hold the node-store lock, write such a fresh digest back unless the output changed while it was hashed, so an edited parent is read once rather than on every run. Edits that restore an old mtime are still detected, because ctime cannot be set by user tools.

Persistent state that changes outside the DAG does not belong in a node workdir. A workdir is a function of its declared inputs, so any identity change gives a fresh empty one; state that must outlive that belongs outside the node store, passed in as a path.

`.rip/dependencies.toml` stores the identity (format, location, provenance hash), the recipe, accumulated config, declared outputs, canonical parents, and `consumed_hash` values.

## External dataset ingestion

A path passed as a bare string config value (e.g. `align(fastq="/data/sample.fastq")`)
is fingerprinted as *text* — necroflow hashes the path string, never the file's
bytes. Editing that file in place changes nothing necroflow can see: the
downstream node stays `UP_TO_DATE` forever. This applies with no ingestion
node at all; there is nothing to compare against.

Ingest external files with `symlink(Type, path)` inside a workflow:

```python
from necroflow import symlink, workflow

@workflow
def build(P, config):
    P.spectra = symlink(Mzml, config["spectra"])
```

Direct Python callers use `symlink(Mzml, path, pipeline=P)`. The helper compiles
an ordinary `symlink_Mzml` rule with output name `file`; it creates the link only
during execution. Type identity and path determine its provenance folder, so aliases,
subpipeline prefixes, and equivalent workflows share one call within a DAG.
Use `symlink_file_rule(name, Type)` when an explicit rule name is needed.
The old `@symlink_file` decorator has been removed; migrating to the generated
rule changes provenance folders when the old rule had a different identity.

`$(realpath ...)` resolves to an absolute path so the symlink survives if the
working directory changes; see `examples/sage_recal/pipeline.py` for a
runnable version. Once the file is behind a symlinked node, the stat signature
follows the link to the real file, so edits are detected like any other parent
change and no `Node.invalidator` is needed.

This is still **in-place overwrite**, not content-addressed versioning: the
ingestion node's `node.relative_path` is fixed by the path string, not by file content,
so a rerun always lands in the same directory, overwriting the previous
result. There is no side-by-side history of dataset versions. If that is
needed, the caller has to bake a distinguishing token (a version tag, a date,
a checksum) into the rule's own config themselves — necroflow does not derive
one from file content automatically.

Do not ingest with a plain copy (`cp {path} {output}`) expecting the same
detection: copying freezes the content at that moment, and nothing ever
revisits the original path again, so a later edit to the source file goes
unnoticed. Use `ln -s`, not `cp`, when the goal is to detect upstream changes.
(A `cp` import is still the right choice for the *config-file* case in
[Generated Config Files](generated-config-files.md#external-config-files),
where the accompanying `Node.invalidator` explicitly re-reads the original
path on every classification — that pattern doesn't rely on the symlink/mtime
trick at all.)

## Concurrency

**Only one necroflow operation may mutate a given node store at a time.**
`run()` acquires an exclusive lock on `nodes/.rip/necroflow.lock` (via
`fcntl.flock`) at startup; CLI result materialization completes before that lock
is released. A
second operation targeting the same node store fails immediately. Running two
instances against *overlapping* node stores (for example `nodes` and
`nodes/sub`) remains unsupported because no OS primitive detects the overlap.

## Null settings in provenance

TOML has no null. In `dependencies.toml`, `config` uses an empty string at each
`None` position and records that position in top-level `config_null_paths`.
Each path is an array of mapping keys (strings) and array indices (integers).
Only listed positions denote null; unlisted empty strings remain real strings.
This covers nested settings and accumulated ancestor settings. CLI/MCP provenance
restores those positions to JSON null. Documents without this field retain their
existing meaning. Identity hashing and parent/identity fields are unchanged.
Provenance serialization is validated before a runner starts or clears outputs;
filesystem failures during the eventual metadata write can still occur.

## Resources and inline recipes

Resource annotations, defaults, call overrides, and resource-file contents are
excluded from the provenance hash. Ordinary scalar settings still participate.
An executable declaration's recipe is the template its body builds, so a
resource value written into the template (say with an f-string) becomes part of
the recipe; use placeholders such as `{threads}` instead. Absolute node-store
paths baked in the same way (`{bam.path}`) are recorded as `<nodes>/...`, so
moving `nodes/` does not change the recipe.
Executed resource quantities are recorded separately as `resources` in
`dependencies.toml`. Cache reuse never rewrites historical execution resources.

[Previous: Where Outputs Live](outputs.md) | [README](../README.md) | [Next: Command-Line Interface](cli.md)
