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

New stores use layout v2: objects are appended to immutable packs and fetched with HTTP Range requests, so publishing needs a few fsyncs per run and clients need far fewer requests. Pass `--format v1` to create a store with one file per object. An existing store keeps its layout. Snapshot roots are identical in both layouts. Before reusing an object that already exists in the store, `publish` reads it back and compares it (`--verify-existing full`, the default). `--verify-existing fast` only compares the stored length. It is faster for republishing but cannot detect same-length corruption in the store.

Source hardlinks are preserved automatically, including links across directories. Publication identifies files sharing a device/inode within the source tree and records the lexicographically smallest root-relative member path as their group anchor. Inode numbers are not stored in the snapshot. Identical independent files remain independent, and links to paths outside the source tree are not recreated.

Snapshots containing hardlink groups use metadata schema v2; snapshots without groups retain the original v1 encoding. The client reads both versions. Older clients reject v2 snapshots rather than expanding their hardlinks into copies. **Republish an existing source to capture its hardlink relationships**: an old snapshot has no information from which to recover them.

Expose `repo/v2/` (or `repo/v1/` for a v1 store) with nginx, Apache, or another static server that supports byte-range requests. See [docs/nginx.conf](docs/nginx.conf) for a local nginx configuration. Allow public access only to `v2/packs/`, `v2/refs/latest` and `v2/refs/indexes` (or `v1/objects/` and `v1/refs/latest`), and keep `private/` inaccessible. No application server or `serve` command is needed.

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

`.mersync/` contains `metadata.db` (a SQLite database of verified Merkle metadata and retention/recovery markers), `root` (the installed snapshot hash), `output.json` (the absolute output directory), `lock`, `metadata.lock`, and a temporary `journal.json` for interrupted syncs. The database replaces the many small files in `cache/v1/objects`; no local `v1/objects` tree is created. SQLite keeps `metadata.db-wal`/`-shm` files next to it while open.

Sync favours speed over per-file durability. Staged and installed files are not fsynced individually; one filesystem flush happens before installation starts and one before the root marker is written. A sync after a completed sync checks the installed tree by layout, size and metadata only. After an interrupted sync, the installed files are verified by content. If either check fails, the next sync heals the tree: every file is rebuilt, reusing chunks of the installed copy that still verify and downloading the rest. Same-size corruption of an unchanged file is only detected by `mersync verify`, or after an interrupted sync. There is no persistent content-chunk cache and no retained payload generations. Unchanged files use temporary hardlinks while preparing an update; chunks of a changed file are reused directly from its verified installed predecessor. Missing chunks are fetched, verified, and streamed into the new file without being stored separately.

Each declared hardlink group is materialized once and its remaining members are linked to that file, sharing its data blocks. Updates preserve groups and handle joins, splits and anchor removal even when file contents are unchanged. `verify` checks both the file contents and the hardlink relationships, rejecting copied aliases and unexpected sharing between independent files. Hardlinks share writes and inode metadata; they are not copy-on-write.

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

The URL points to the store root containing `v1/` or `v2/`, uses an absolute local path, and percent-encodes special characters (for example, `%20` for a space). No `--allow-http` is needed. Local sync supports both snapshots and incremental packages, verifies object hashes, and caches metadata in `.mersync/metadata.db`. Retention and recovery markers are written to the destination database; the source store is only read. The existing JSON `http` metrics field also reports local reads, with `requests` remaining zero.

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

Reports use version 2 when either snapshot contains hardlinks, otherwise version 1. Version 2 file ADD/UPDATE records optionally include `hardlink`, the target group's root-relative anchor; absence means an independent file. A topology-only change produces an UPDATE even when `old` and `new` file object hashes are equal. Changed payloads belonging to the same group share an inode within `files/`. The anchor may be unchanged and therefore absent from the package: consumers restoring a tree must use the report to link to that installed anchor, while database importers can process the payloads as ordinary records. Package retries also verify relationships between included payloads.

Unchanged files have no payload. Deleted paths are listed, without deleting consumer files or database records. Directory additions preserve empty directories. The whole package is published after its files/report are verified. The report must be inside the package and outside `files/`. Retry with the same roots verifies an existing package; conflicting roots or modified payloads fail.

The baseline's metadata must be available locally or on the retained server snapshot. Importer caches can be partial; keep the server snapshot until clients have fetched any required comparison nodes. Database import and checkpoint commits belong to the caller. Downloading does not advance a confirmed import checkpoint. After import, payloads may be removed while retaining comparison metadata. When the state has a verified installed snapshot matching the baseline, exports reuse its file chunks; otherwise changed payloads are fetched from the source. Exports do not persist a separate content cache.

## Inspect, diff and garbage collection

```sh
mersync inspect --store ./repo <metadata-object-hash>
mersync diff --store ./repo <old-root> <new-root>
mersync gc --store ./repo --dry-run
mersync gc --store ./repo --apply
mersync gc --store ./import-state --apply
mersync gc --store ./installed/.mersync --apply
```

`inspect` verifies and prints metadata as JSON; chunk bytes are not metadata objects. `diff` emits the same change-report schema without reading content. `gc` defaults to dry-run and locks against concurrent publication/downloads. It retains published snapshot roots (`private/retained/`) and client comparison roots (inside `metadata.db`); comparison roots preserve metadata without pinning content. Successful CLI syncs automatically remove orphan cache objects and legacy cached content, keeping comparison roots in the metadata database. Existing `cache/` directories are automatically migrated on initialization, sync or verification; their verified metadata and pending/retained roots are committed to the database before the old cache is removed. Legacy raw chunks are discarded. Published source snapshots and comparison metadata have no automatic retention expiry.

## Current limits

Requests run sequentially with a bound of one, connection reuse, timeouts, and bounded retries. With v2 stores, adjacent chunks and the uncached children of a directory page are fetched with single range requests. Changed files are reconstructed in full, reusing chunks from their installed predecessor; unchanged files retain their inode through temporary hardlinks. Cross-file chunk reuse, reflinks and whole-tree atomic installation are not implemented. JSON is inspection/report output, not an alternative wire format. Per-record database checkpoint APIs, signatures, automatic retention expiry, and client adoption of unmanaged files are future work. POSIX permissions other than executable bits, ownership, ACLs and xattrs are outside v1.

See [DESIGN.md](DESIGN.md) for exact schemas and Buzhash constants, [SPEC.md](SPEC.md) for requirements, and [docs/benchmarks.md](docs/benchmarks.md) for the benchmark runner and validation limits.

For publishing performance measurements, run `cargo bench -p mersync-publisher --bench hashing`.
It separates hashing, chunking, durable object writes and complete publishing; see [benchmark instructions and performance review](docs/benchmarks.md#publishing-and-hashing-benchmark).

Publishing batches durable object writes (v1) or appends them to one pack per publication (v2) while preserving object hashes. Every object is durable before its snapshot reference is published.
