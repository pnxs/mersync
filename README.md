# mersync

Rust file-tree snapshots and incremental change packages, served by ordinary static HTTP hosting. Files and directories form a Merkle tree; equal subtrees are skipped. Content-defined Buzhash chunks reuse unchanged portions of edited files. Canonical CBOR is the only stored metadata format; JSON reports and `inspect` make it readable.

Build and test (Linux, Rust 1.89 or newer):

```sh
cargo build --release --locked
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The binary is `target/release/mersync`. Tests open a localhost HTTP listener, so restricted sandboxes need permission for that test command.

## Publish and serve

```sh
mersync publish --source ./dataset --store ./repo --json
```

The output includes the snapshot root. Files must stay unchanged during scanning; use a filesystem snapshot or quiesce writers. Source and store must not overlap. Symlinks, special files and non-UTF-8 names are rejected. Executable bits and empty directories are preserved; add `--timestamps` to preserve mtime. Chunk parameters can be set with `--min-chunk`, `--max-chunk`, and `--mask-bits`.

Expose `repo/v1/` with nginx, Apache, or another static server. See [docs/nginx.conf](docs/nginx.conf) for a local nginx configuration. Allow public access only to `v1/objects/` and `v1/refs/latest`, and keep `private/` inaccessible. No application server or `serve` command is needed.

## Complete snapshots

```sh
mersync sync --url https://example.org/feed --target <trusted-root> \
  --state ./state --output ./installed --json
mersync status --state ./state
mersync verify --state ./state
```

Consumers read `installed/active/`. Generation directories are immutable; never edit them. Sync downloads verified objects to `state/cache/`, reconstructs the target into staging, fsyncs it, and atomically switches the active symlink. Earlier generations remain available. Roll back by synchronizing to their root hash. Repeating a completed target skips transfer; run `verify` to detect external file changes.

The state and output directories must not overlap. A state directory belongs to one snapshot output; cache, state, and output writers are locked. Interrupted sync leaves the active pointer authoritative and can be retried. An unfinished snapshot download prevents cache GC until it is resumed.

`--target latest` resolves and pins the ref once. HTTPS is required by default. For a local HTTP server, explicitly pass `--allow-http`. In production, obtain the target root through a trusted channel and pass it explicitly: object hashes establish integrity, and `latest` is not a signed release announcement. Signature envelopes are not yet implemented.

## Incremental import packages

```sh
mersync sync --mode incremental --url https://example.org/feed \
  --from <baseline-root> --target <target-root> --state ./import-state \
  --output ./package --changes ./package/changes.json --json
```

The new package contains:

```text
package/
  changes.json
  files/<relative-path>   # only added/updated files
```

`changes.json` contains `version`, `from`, `to`, and streamed `changes` records. Each record has `operation` (`ADD`, `UPDATE`, `DELETE`), `path`, `kind` (`file`, `directory`), `old`, `new`, `size`, and `digest`. Inapplicable fields are null. The root directory's metadata update has an empty path. Renames are delete/add; removed directories include deletion records for their descendants. Metadata-only file changes are updates. A directory's descendant changes do not themselves generate a directory update.

Unchanged files have no payload. Deleted paths are listed, without deleting consumer files or database records. Directory additions preserve empty directories. The whole package is published after its files/report are verified. The report must be inside the package and outside `files/`. Retry with the same roots verifies an existing package; conflicting roots or modified payloads fail.

The baseline's metadata must be available locally or on the retained server snapshot. Importer caches can be partial; keep the server snapshot until clients have fetched any required comparison nodes. Database import and checkpoint commits belong to the caller. Downloading does not advance a confirmed import checkpoint. After import, payloads and cached content chunks may be removed while retaining comparison metadata.

## Inspect, diff and garbage collection

```sh
mersync inspect --store ./repo <metadata-object-hash>
mersync diff --store ./repo <old-root> <new-root>
mersync gc --store ./repo --dry-run
mersync gc --store ./repo --apply
mersync gc --store ./import-state/cache --apply
```

`inspect` verifies and prints metadata as JSON; chunk bytes are not metadata objects. `diff` emits the same change-report schema without reading content. `gc` defaults to dry-run and locks against concurrent publication/downloads. It retains published snapshot roots (`private/retained/`) and importer comparison roots (`private/import-roots/`); importer roots preserve cached metadata without pinning content. Published snapshots/generations have no automatic retention expiry, so GC mainly removes orphan objects until a retention policy is added.

## Current limits

Requests run sequentially with a bound of one, connection reuse, timeouts, and bounded retries. Full snapshot materialization currently rewrites files from chunks; hardlink/reflink reuse is not implemented. JSON is inspection/report output, not an alternative wire format. Per-record database checkpoint APIs, signatures, automatic retention expiry, and client adoption of unmanaged files are future work. POSIX permissions other than executable bits, ownership, ACLs and xattrs are outside v1.

See [DESIGN.md](DESIGN.md) for exact schemas and Buzhash constants, [SPEC.md](SPEC.md) for requirements, and [docs/benchmarks.md](docs/benchmarks.md) for the benchmark runner and validation limits.
