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
mersync init ./installed
cd ./installed
mersync sync --url https://example.org/feed --target <trusted-root> \
  --json
mersync status
mersync verify
```

`mersync init [directory]` creates `.mersync/` in the specified directory (the current directory by default). Repeating initialization preserves existing state. Like Git's `.git` discovery, `sync`, `status`, and `verify` search the current directory and then its parents for the nearest `.mersync/`. If none exists, they ask you to initialize a directory. From a subdirectory, `sync` still targets the initialized root.

Consumers read files directly in `installed/`. The output matches the published tree, with `.mersync/` as its only additional entry. `.mersync` is reserved at the snapshot root; a snapshot containing that entry is rejected. Keep the installed tree unchanged while syncing. Repeating a completed target verifies local files and skips content transfer; `verify` detects missing, modified and unexpected files.

`.mersync/` contains `cache/` (verified Merkle metadata only), `root` (the installed snapshot hash), `output.json` (the absolute output directory), `lock`, and a temporary `journal.json` for interrupted syncs. There is no persistent content-chunk cache and no retained payload generations. Unchanged files use temporary hardlinks while preparing an update; chunks of a changed file are reused directly from its verified installed predecessor. Missing chunks are fetched, verified, and streamed into the new file without being stored separately.

Staging and backup directories exist under `.mersync/` only during an update. Changed files temporarily require space for their old and new contents. After all files are verified, root entries are moved into place and the installed root marker is committed; staging and backups are removed. Installation of a whole tree is not atomic: an interruption during those moves can leave a partial tree. The journal makes the next sync finish the pending installation, and `verify` refuses to report success while a journal exists. Pause consumers during installation if they require a consistent view of the entire tree.

Existing `active`/`generations` installations are migrated on the next successful sync, including when the requested snapshot is unchanged. Legacy payload generations, the outer lock and cached content chunks are removed after installation. Rollback to an older root reconstructs it from installed files and the retained source snapshot; no local historical payload copy is kept.

`sync --output PATH` can initialize and synchronize an explicit output directly; `status --output PATH` and `verify --output PATH` select its `.mersync/` without discovery. Existing installations can continue to use `--state PATH` on all three commands as an explicit override for cache and journal placement; output locks and transaction directories still live in the output's `.mersync/`.

A state directory belongs to one snapshot output. It may be the output's `.mersync/` or a separate directory; other overlaps are rejected. Cache, state, and output writers are locked. Download or preparation failures leave installed files unchanged. An unfinished snapshot download prevents cache GC until it is resumed. An uninitialized output containing unmanaged files is rejected.

`--target latest` resolves and pins the ref once. Network sources require HTTPS by default. For a local HTTP server, explicitly pass `--allow-http`. In production, obtain the target root through a trusted channel and pass it explicitly: object hashes establish integrity, and `latest` is not a signed release announcement. Signature envelopes are not yet implemented.

For local tests, `file://` URLs read a published store directly without an HTTP server:

```sh
mersync publish --source ./dataset --store ./repo
mersync init ./installed
mersync sync --url "file://$(pwd)/repo" --target latest --output ./installed
mersync verify --output ./installed
```

The URL points to the store root containing `v1/`, uses an absolute local path, and percent-encodes special characters (for example, `%20` for a space). No `--allow-http` is needed. Local sync supports both snapshots and incremental packages, verifies object hashes, and caches metadata in `.mersync/cache/`. Retention and recovery markers are written to the destination cache; the source store is only read. The existing JSON `http` metrics field also reports local reads, with `requests` remaining zero.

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

The baseline's metadata must be available locally or on the retained server snapshot. Importer caches can be partial; keep the server snapshot until clients have fetched any required comparison nodes. Database import and checkpoint commits belong to the caller. Downloading does not advance a confirmed import checkpoint. After import, payloads may be removed while retaining comparison metadata. When the state has a verified installed snapshot matching the baseline, exports reuse its file chunks; otherwise changed payloads are fetched from the source. Exports do not persist a separate content cache.

## Inspect, diff and garbage collection

```sh
mersync inspect --store ./repo <metadata-object-hash>
mersync diff --store ./repo <old-root> <new-root>
mersync gc --store ./repo --dry-run
mersync gc --store ./repo --apply
mersync gc --store ./import-state/cache --apply
mersync gc --store ./installed/.mersync/cache --apply
```

`inspect` verifies and prints metadata as JSON; chunk bytes are not metadata objects. `diff` emits the same change-report schema without reading content. `gc` defaults to dry-run and locks against concurrent publication/downloads. It retains published snapshot roots (`private/retained/`) and client/importer comparison roots (`private/import-roots/`); comparison roots preserve cached metadata without pinning content. Successful CLI syncs automatically remove orphan cache objects and legacy cached content, converting old cache retention markers to metadata-only roots. Published source snapshots and comparison metadata have no automatic retention expiry.

## Current limits

Requests run sequentially with a bound of one, connection reuse, timeouts, and bounded retries. Changed files are reconstructed in full, reusing chunks from their installed predecessor; unchanged files retain their inode through temporary hardlinks. Cross-file chunk reuse, reflinks and whole-tree atomic installation are not implemented. JSON is inspection/report output, not an alternative wire format. Per-record database checkpoint APIs, signatures, automatic retention expiry, and client adoption of unmanaged files are future work. POSIX permissions other than executable bits, ownership, ACLs and xattrs are outside v1.

See [DESIGN.md](DESIGN.md) for exact schemas and Buzhash constants, [SPEC.md](SPEC.md) for requirements, and [docs/benchmarks.md](docs/benchmarks.md) for the benchmark runner and validation limits.
