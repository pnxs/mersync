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

Commands print readable text. Options for every command:

- `--json` prints one machine-readable JSON object instead (the change list for `diff`).
- `-q`/`--quiet` prints nothing except errors; the exit status still reports failure.
- Sync and clone refresh an in-place statistics display on stderr every two seconds and at completion (plain lines when redirected). Debug logs appear above the display. Statistics include: phase, changed-file count and full sizes, bytes received/read, metadata bytes, recent and average transfer rates, bytes written, locally reused bytes, bytes reused from the download cache (`resumed`), and request count. Changed-file size is not an estimate of the download delta; totals appear after comparison (after reconstruction for a first installation). Rates count response-body bytes, including retries and prefetch, and exclude HTTP headers. `--no-progress` hides these periodic statistics while keeping the final summary; `--quiet` and `--json` also suppress them. JSON sync results include a `progress` counters object.
- `--debug[=LEVEL]` prints diagnostic traces to stderr. `--debug` (level `debug`) shows every HTTP request or local store read with its byte range, status, size and kind (metadata, chunks or prefetch), index loading, and each file a sync writes. `--debug=trace` adds every object lookup (local cache, prefetch or pack location) and each unchanged or linked file. `info`, `warn` and `error` narrow the output. Without `--debug`, warnings such as HTTP retries are shown unless `--quiet` is given; `RUST_LOG` can still select any target.
- `-C DIR` runs as if started in `DIR`.

## Initialize and configure a store

```console
$ mersync store init ./repo --min-chunk 16KiB --max-chunk 256KiB --mask-bits 16 --max-pack-size 64MiB
$ mersync store config ./repo
$ mersync store config ./repo --max-pack-size 32MiB
$ mersync store publish ./dataset ./repo
```

`store init` creates an empty store with no published version and saves defaults in `private/config.json`. It refuses to overwrite an existing store; use `store config` to inspect or update one. Configuration is loaded and validated whenever a local store is opened. Older stores without this file retain the previous defaults: 16 KiB minimum chunks, 256 KiB maximum chunks, 16 mask bits, 1 GiB maximum packs, no timestamps or depth limit, and full verification. Clients do not read this private file: snapshots contain their own chunking parameters.

`init`, `config`, and `publish` accept `--min-chunk`, `--max-chunk`, `--mask-bits`, `--max-pack-size`, `--timestamps[=true|false]`, `--max-depth`, `--no-max-depth`, and `--verify-existing full|fast`. Sizes accept byte counts or suffixes such as `64MiB`. Omitted settings inherit existing defaults. Publish options override configuration for that invocation only; `store config` persists changes. Changing chunking affects new snapshots and can reduce reuse across versions; existing snapshots remain readable.

Content chunks can be at most 1 MiB. Pack limits range from 8 MiB (enough for the largest metadata object) to 1 GiB. Publishing reuses existing chunks **and metadata objects** and writes only new objects, rolling over packs at the configured limit. Republishing identical content needs no new pack. Updating the limit leaves existing packs intact until GC; `store gc --apply` splits oversized packs and respects the limit during compaction. Smaller packs do not require clients to fetch complete indexes: selective lookup pages are independently bounded.

## Publish and serve

```console
$ mersync store publish ./dataset ./repo
Published snapshot 94e7162f467b3eba6cd13726c7b0b84ab18caf2ec6bcf68f7bd777d1bb127d17
  from  /home/me/dataset
  into  /home/me/repo
  time  0.16 s
```

The printed hash is the snapshot root. Files must stay unchanged during scanning; use a filesystem snapshot or quiesce writers. Source and store must not overlap. Symlinks, special files and non-UTF-8 names are rejected. Executable bits and empty directories are preserved; add `--timestamps` to preserve mtime. `--max-depth N` keeps separate directory nodes only down to depth N (the root is 0): a directory at that depth lists its whole subtree, so trees with many small directories need fewer objects and lookups per change. Directory listings and chunk lists use content-defined page boundaries, so adding or removing a file, or inserting bytes into a file, only rewrites nearby pages. Chunk parameters can be set with `--min-chunk`, `--max-chunk`, and `--mask-bits`.

The store keeps objects in immutable packs that clients fetch with HTTP Range requests, so clients fetch selected ranges instead of whole packs. Before reusing an object that already exists in the store, `store publish` reads it back and compares it (`--verify-existing full`, the default). `--verify-existing fast` only compares the stored length. It is faster for republishing but cannot detect same-length corruption in the store.

Source hardlinks are preserved automatically, including links across directories. Publication identifies files sharing a device/inode within the source tree and records the lexicographically smallest root-relative member path as their group anchor. Inode numbers are not stored in the snapshot. Identical independent files remain independent, and links to paths outside the source tree are not recreated.

A snapshot's flag records whether it contains hardlink groups, so clients skip group checks for trees without links.

Expose `repo/v1/` with nginx, Apache, or another static server that supports byte-range requests. See [docs/nginx.conf](docs/nginx.conf) for a local nginx configuration. Allow public access only to `v1/packs/`, `v1/refs/latest`, `v1/refs/indexes`, `v1/refs/lookup`, and `v1/lookup/`, plus `v1/refs/names/` for named versions, and keep `private/` inaccessible. No application server or `serve` command is needed.

Opening or creating a store installs `private/.htaccess` with `Require all denied` if the file is missing. Existing administrator files are preserved. Apache 2.4 honors this only when authorization overrides are enabled for that directory (`AllowOverride AuthConfig`, `AllowOverride All`, or an appropriate `AllowOverrideList`); see [Apache's override documentation](https://httpd.apache.org/docs/current/en/mod/overrides.html). This file is not a universal HTTP access control: nginx and other servers that ignore `.htaccess` still need server-side restrictions. The nginx example explicitly denies `/private/`.

### Selective index loading

New publications maintain a hash-routed lookup tree. On a cache miss the client reads the 130-byte `v1/refs/lookup` pointer, follows only the routing pages for the object's hash, then fetches the matching leaf. Routing pages are 529 bytes; leaves contain at most 256 locations (19,457 bytes). No complete `.idx` files or index list are needed on this path. Leaf locations persist in the client SQLite cache; routing pages use a bounded in-memory cache. Packs remain range-readable and use the configured size cap (1 GiB by default), with at most 1,048,576 objects each.

Rebuild lookup pages without republishing the stored data:

```console
$ mersync store reindex ./repo
```

Serve `v1/refs/lookup` and `v1/lookup/<prefix>/*.lix` using the supplied nginx configuration. Lookup pages use the first two hexadecimal hash characters as a directory prefix, for example `v1/lookup/ab/ab….lix`. Lookup metadata is required; missing or malformed pointers fail. Flat lookup paths and previous development layouts are unsupported. Recreate and republish development stores using the current format; simply renaming a directory does not convert the pack hash domain or index header.

Publication rewrites only affected lookup paths. GC rebuilds locations and removes obsolete lookup pages; clients refresh and retry if a page or pack disappears during GC. Lookup pages add publisher disk space alongside compact pack indexes, trading that space for selective client downloads. A full-store scan may still load every leaf; the benefit is avoiding unrelated locations during partial access and incremental updates. Changes to the lookup root clear obsolete cached locations but preserve cached snapshot metadata.

Cold HTTP clones load the compact `.idx` files once instead of walking thousands of `.lix` pages. During reconstruction they read aligned 8 MiB pack blocks shared across files, with a 64 MiB memory cache and an anonymous temporary disk buffer. The buffer prevents repeat downloads when filesystem and pack order differ; it is discarded on completion, error, or process exit. Allow temporary disk space up to the pack bytes fetched, in addition to the staged output. Metadata discovered inside blocks is verified and retained. Cold clones can fetch unused bytes in a needed block and load indexes for retained versions; incremental syncs and exports keep selective lookups and narrow ranges. Local `file://` sources use exact reads without the disk buffer. Existing stores need no republishing for this optimization.

## HTTP authentication and mutual TLS

Set authentication when cloning or with `mersync init` on an existing client directory:

```console
$ mersync clone https://example.com/data ./copy --http-user reader --http-password-file /secure/store-password
$ mersync clone https://example.com/data ./copy --http-bearer-token-env STORE_TOKEN
$ mersync clone https://example.com/data ./copy --tls-client-cert /secure/client.pem --tls-client-key /secure/client-key.pem --tls-ca-cert /secure/ca.pem
$ mersync -C ./copy sync
```

For Basic authentication, use `--http-user` with either `--http-password-file` or `--http-password-env`. For bearer authentication, use either `--http-bearer-token-file` or `--http-bearer-token-env`. Environment options take a variable name; that variable must be set when the client runs. Secret files contain UTF-8 text; a terminal LF or CRLF is ignored. Basic and bearer authentication are mutually exclusive, and either can be combined with mTLS.

For mutual TLS (mTLS), supply both `--tls-client-cert` and `--tls-client-key`: the first points to a PEM client certificate chain, and the second to its matching, unencrypted PEM private key. Supplying only one is rejected. These files identify the client; configure the static HTTPS server separately with its own server certificate/key and trust for the client's certificate.

`--tls-ca-cert` optionally adds a PEM CA bundle to the standard server trust roots; hostname and certificate verification remain enabled. Use it when the server's certificate is signed by a private CA. It can be used alone without a client certificate/key, and is not required for mTLS when the server's certificate is already trusted. All three TLS options require an `https://` URL.

Set these options on `clone` or `init`; subsequent `sync` commands use the saved settings. For example, to configure mTLS on an existing client directory:

```console
$ mersync -C ./copy init --tls-client-cert /secure/client.pem --tls-client-key /secure/client-key.pem --tls-ca-cert /secure/ca.pem
$ mersync -C ./copy sync
```

Configuration saves only the username, environment variable names, and absolute file paths in `.mersync/config.json`. Secret values and private keys are not copied there. Credentials are loaded when the client opens a connection source, so subsequent commands pick up rotated files or environment values. All remote operations, including sync, export, verify, and tree inspection, use these settings. Authenticated redirects must remain on the same origin.

```console
$ mersync -C ./copy init --http-bearer-token-file /secure/new-token
$ mersync -C ./copy init --clear-auth
```

Supplying authentication options replaces the saved authentication settings. Changing the store URL clears the old settings unless new ones are supplied. `--clear-auth` removes both HTTP credentials and custom TLS settings. A local `file://` source does not accept HTTP/TLS options.

## Complete snapshots

```console
$ mersync clone https://example.org/feed ./installed
Installed 94e7162f467b3eba6cd13726c7b0b84ab18caf2ec6bcf68f7bd777d1bb127d17 into /home/me/installed
  changes   2 files, 2.9 MiB written
  transfer  2.9 MiB downloaded in 6 requests
  time      0.31 s
$ cd installed
$ mersync sync
Updated /home/me/installed to ff882d417202d641b38c9832bae880866a957f81bafd5c0e6d336f7a09f09745
  from      94e7162f467b3eba6cd13726c7b0b84ab18caf2ec6bcf68f7bd777d1bb127d17
  changes   1 file, 5 B written
  transfer  922 B downloaded in 4 requests
  time      0.07 s
$ mersync status
Directory  /home/me/installed
Store      https://example.org/feed
Snapshot   ff882d417202d641b38c9832bae880866a957f81bafd5c0e6d336f7a09f09745
$ mersync verify
/home/me/installed matches snapshot ff882d417202d641b38c9832bae880866a957f81bafd5c0e6d336f7a09f09745
```

`mersync clone URL [DIR]` creates the directory (the current directory by default), records the store in `.mersync/config.json` and installs the latest snapshot. Inside the directory, or any subdirectory, `mersync sync` brings it up to date; like Git's `.git` discovery, `sync`, `status`, `verify` and `export` use the nearest directory containing `.mersync/`. `sync --target HASH` installs a specific snapshot, which also rolls back. `mersync init [DIR] --url URL` prepares a directory without syncing, or changes the store an existing directory follows.

Consumers read files directly in `installed/`. The output matches the published tree, with `.mersync/` as its only additional entry. `.mersync` is reserved at the snapshot root; a snapshot containing that entry is rejected. Keep the installed tree unchanged while syncing. Repeating a completed target verifies local files and skips content transfer; `verify` detects missing, modified and unexpected files.

`.mersync/` contains `metadata.db` (a SQLite database of verified Merkle metadata, cached pack index entries and retention/recovery markers), `root` (the installed snapshot hash), `config.json` (the store URL and the directory relative to `.mersync/`, so a directory can be moved), `lock`, `metadata.lock`, a temporary `journal.json` for interrupted syncs, and `downloads.db` while payload downloads are pending. SQLite keeps `metadata.db-wal`/`-shm` files next to it while open.

Sync favours speed over per-file durability. Staged and installed files are not fsynced individually; one filesystem flush happens before installation starts and one before the root marker is written. After a completed sync the installed tree is trusted, so a sync only reads metadata for what changed: an up-to-date sync does no tree walk at all. Files kept unchanged inside a changed directory get a quick size and metadata check and are rebuilt if they differ. After an interrupted sync the installed files are verified by content, and a mismatch heals the tree: every file is rebuilt, reusing chunks of the installed copy that still verify and downloading the rest. Other local modifications are found by `mersync verify`. There are no retained payload generations after successful syncs. Unchanged files use temporary hardlinks while preparing an update; chunks of a changed file are reused directly from its verified installed predecessor. Missing chunks are fetched, verified, and committed in bounded batches to a temporary persistent `downloads.db` before reconstruction consumes them.

Each declared hardlink group is materialized once and its remaining members are linked to that file, sharing its data blocks. Updates preserve groups and handle joins, splits and anchor removal even when file contents are unchanged. `verify` checks both the file contents and the hardlink relationships, rejecting copied aliases and unexpected sharing between independent files. Hardlinks share writes and inode metadata; they are not copy-on-write.

Staging and backup directories exist under `.mersync/` only during an update. Changed files temporarily require space for their old and new contents. After all files are verified, root entries are moved into place and the installed root marker is committed; staging and backups are removed. Installation of a whole tree is not atomic: an interruption during those moves can leave a partial tree. The journal makes the next sync finish the pending installation, and `verify` refuses to report success while a journal exists. Pause consumers during installation if they require a consistent view of the entire tree.

Rollback to an older root reconstructs it from installed files and the retained source snapshot; no local historical payload copy is kept.

To resume after Ctrl-C, a process crash, or a download error, run `mersync sync` again. Completed download batches are reused from `downloads.db`, with every chunk hash checked again. The partially built staging tree is reconstructed, using cached downloads and verified installed chunks, rather than trusting partial files. If latest has advanced, chunks shared with the new target remain reusable; use `--target HASH` to finish a particular version. The in-flight batch (normally about 8 MiB), and speculative pack bytes not yet committed as chunks, may need downloading again. Restarted cold installs avoid speculative block reads that would redownload cached content. The download cache survives errors and is deleted after successful installation; while syncing it needs additional disk space approximately equal to the downloaded content, plus SQLite overhead. Exports are unchanged.

Download or preparation failures leave installed files unchanged. An unfinished snapshot download prevents cache GC until it is resumed. A directory that already contains files other than `.mersync/` is rejected rather than taken over.

The latest snapshot is resolved and pinned once per sync. Network sources require HTTPS by default. For a local HTTP server, explicitly pass `--allow-http`. In production, obtain the target root through a trusted channel and pass it explicitly: object hashes establish integrity, and `latest` is not a signed release announcement. Signature envelopes are not yet implemented.

For local tests, `file://` URLs read a published store directly without an HTTP server:

```sh
mersync store publish ./dataset ./repo
mersync clone "file://$(pwd)/repo" ./installed
mersync -C ./installed verify
```

The URL points to the store root containing `v1/`, uses an absolute local path, and percent-encodes special characters (for example, `%20` for a space). No `--allow-http` is needed. Local sync supports both snapshots and incremental packages, verifies object hashes, and caches metadata in `.mersync/metadata.db`. Retention and recovery markers are written to the destination database; the source store is only read. The JSON `http` metrics field also reports local reads, with `requests` remaining zero.

## Incremental import packages

```sh
cd ./installed        # or a directory prepared with `mersync init DIR --url URL`
mersync export --from <baseline-root> --target <target-root> ../package
```

The new package contains:

```text
package/
  changes.json
  files/<relative-path>   # only added/updated files
```

`changes.json` contains `version`, `from`, `to`, and streamed `changes` records. Each record has `operation` (`ADD`, `UPDATE`, `DELETE`), `path`, `kind` (`file`, `directory`), `old`, `new`, `size`, and `digest`. Inapplicable fields are null. The root directory's metadata update has an empty path. Renames are delete/add; removed directories include deletion records for their descendants. Metadata-only file changes are updates. A directory's descendant changes do not themselves generate a directory update.

File ADD/UPDATE records optionally include `hardlink`, the target group's root-relative anchor; absence means an independent file. A topology-only change produces an UPDATE even when `old` and `new` file object hashes are equal. Changed payloads belonging to the same group share an inode within `files/`. The anchor may be unchanged and therefore absent from the package: consumers restoring a tree must use the report to link to that installed anchor, while database importers can process the payloads as ordinary records. Package retries also verify relationships between included payloads.

Unchanged files have no payload. Deleted paths are listed, without deleting consumer files or database records. Directory additions preserve empty directories. The whole package is published after its files/report are verified. Retry with the same roots verifies an existing package; conflicting roots or modified payloads fail.

The baseline's metadata must be available locally or on the retained server snapshot. Importer caches can be partial; keep the server snapshot until clients have fetched any required comparison nodes. Database import and checkpoint commits belong to the caller. Downloading does not advance a confirmed import checkpoint. After import, payloads may be removed while retaining comparison metadata. When the directory has the baseline installed and it verifies, exports reuse its file chunks; otherwise changed payloads are fetched from the source. Exports do not persist a separate content cache.

## Manage a published store

```console
$ mersync store status ./repo
$ mersync store versions ./repo
$ mersync store forget ./repo <old-snapshot-hash>          # preview
$ mersync store forget ./repo <old-snapshot-hash> --apply  # release retention
$ mersync store gc ./repo                                # preview cleanup
$ mersync store gc ./repo --apply                        # delete and compact
$ mersync store retain ./repo <snapshot-hash>             # protect again before GC
```

These commands manage an existing local publication directory and support `--json`, `--quiet`, and `-C`. `status` reports the latest snapshot and directory-root hash, retained version count, indexed object count and payload bytes, pack/index counts, and pending downloads. Payload bytes exclude indexes, the lookup database, and orphaned packs; this is an inventory, not a full integrity check.

`versions` lists protected snapshot hashes and their directory-root hashes, with latest first and the rest sorted by hash, including names and their creation dates. Every publication is retained automatically. `forget` releases an explicitly selected old snapshot, and refuses the latest snapshot; its objects remain until `gc --apply`. Forgotten versions disappear from this list unless a named ref still protects them. `retain` can protect a known snapshot again while all its objects still exist. Shared objects used by retained snapshots, named refs, or latest survive cleanup. Keep versions needed by clients for rollback or incremental comparisons. GC also compacts packs and removes orphaned pack/index files; its reported bytes count unreachable indexed payload, not total disk space reclaimed. The existing `mersync gc DIR` command remains available.

### Named versions

```console
$ mersync store publish ./source ./repo --name v1.2.0
$ mersync store tag ./repo stable v1.2.0
$ mersync store refs ./repo
$ mersync clone https://example.com/data ./copy --target v1.2.0
$ mersync sync --target stable
$ mersync store untag ./repo stable          # preview
$ mersync store untag ./repo stable --apply
```

Inside a clone, `mersync store versions` and `mersync store refs` use the source URL, HTTP permission, and authentication saved in the nearest `.mersync/config.json`. Discovery also works from subdirectories and with `-C`. Supply `--url URL` (or a positional URL) to query another source, with its own authentication options and `--allow-http` if needed. Explicit local paths remain supported.

Remote listing reads the public `v1/refs/catalog.json`, maintained when publishing or changing references and retention. For stores created by older versions, run `mersync store reindex DIR` on the publisher once to generate it. Listing queries the source's current versions without syncing the clone.

Other store commands can omit the path when the configured URL is `file://`; store management still requires local filesystem access. Use `mersync store tag NAME [--target HASH_OR_NAME]` with a configured local store; the explicit-path syntax remains available.

`store tag DIR NAME [HASH_OR_NAME]` creates a name for a given snapshot hash or existing named version; omitting the version defaults to `latest`. Names use 1–128 ASCII letters, digits, dots, underscores or hyphens, starting with a letter or digit. `latest`, `indexes`, and snapshot hashes are reserved. Names are immutable: an existing name is rejected even if its target is unchanged. Delete it explicitly before reusing it.

Each named ref contains `name`, `snapshot`, and `created_at` (UTC RFC 3339). The date records creation of the name, not the original snapshot. Multiple names can point to the same snapshot with different dates; old unnamed snapshots have no inferred date. `store refs --json` exposes this metadata, and `store versions` includes it alongside root hashes. `clone`, `sync`, and `export --target` accept names as well as hashes and resolve them once per operation.

Named refs independently protect snapshots from GC. To collect an old named version, delete all its names with `untag --apply` and release its automatic hash retention with `forget --apply`, then run `gc --apply`. Latest always remains protected. Ref deletion previews by default. Ref files are public JSON under `v1/refs/names/`; allow that path in static hosting (see the updated nginx example). Publication writes packs before the named ref and then updates latest; interruption can leave a valid named ref while latest still points at the previous publication.

## Inspect, diff and garbage collection

```console
$ mersync tree                      # directories of the installed snapshot
$ mersync tree --files sub          # one directory, with its files
$ mersync tree data/big.parquet     # one file with its chunks and offsets
$ mersync tree --store ./repo --snapshot <root> --all
$ mersync diff                      # installed snapshot -> configured server latest
$ mersync diff -v                   # also show per-file chunk counts and byte changes
$ mersync diff --target release-2   # preview a named version or snapshot hash
$ mersync diff ./repo <old-root> <new-root>
+ added-file
~ changed-file
- removed-dir/
3 changes
$ mersync diff ./repo <old-root> <new-root> --verbose
~ data.bin  [chunks: 2/6 different, 4 reused (66.7%); total 3 -> 6]  [data: 128 KiB different, 256 KiB reused; total 192 KiB -> 384 KiB]
1 change
Chunks (changed files): 2/6 different, 4 reused (66.7%); total 3 -> 6
Data (changed files): 128 KiB different, 256 KiB reused (66.7%); total 192 KiB -> 384 KiB
Estimated content download: 128 KiB (excludes metadata and protocol overhead)
$ mersync inspect ./repo <metadata-object-hash>
$ mersync gc ./repo
Would remove 12 objects (3.4 MiB); run again with --apply to delete them.
$ mersync gc ./repo --apply
```

Without positional arguments, `diff` finds the enclosing mersync directory (like `sync`), uses its configured URL and authentication, and compares the installed snapshot against the server's latest snapshot. `--target NAME_OR_HASH` selects another target. It downloads only metadata, may populate the metadata cache, and does not install files or change the installed snapshot. It compares snapshot contents rather than inspecting local edits. An installed snapshot baseline is required. Interrupted syncs do not block previews: the output identifies the snapshot baseline, pending target, and sync phase. During installation, visible files may reflect an incomplete sync; the comparison still uses snapshots. The explicit `diff STORE OLD NEW` form remains available for local stores. Both forms support `--verbose`, `--json`, and `--quiet`.

`diff -v` (`--verbose`) reads chunk-list metadata for each changed file and reports different/total target chunks, reused chunks and their percentage, and old → new totals. A target chunk is reusable if its hash and length appear anywhere in the old version of that same file; moved and repeated chunks count as reusable. Counts describe chunk occurrences, not unique hashes. Data statistics sum actual chunk lengths and show a separate byte reuse percentage. Added files have all chunks different, deleted files report their old chunks as removed, and metadata-only changes can have zero different chunks. Empty files have zero chunks. Unchanged files are skipped and cross-file reuse is not counted. Payload bytes are never read. With `--json --verbose`, file changes gain a `chunks` object with `old_total`, `total`, `different`, and `reused`, plus `old_bytes`, `total_bytes`, `different_bytes`, and `reused_bytes` (exact byte counts); a final `chunk_summary` object sums those counts across changed files. Text output ends with the same totals and an overall reuse percentage calculated from summed counts. Unchanged files are excluded, and deleted files contribute only to the old total. The estimated content download is `different_bytes`, assuming the old file contents are available and valid. It is a per-file payload estimate: metadata, protocol overhead, retries, and range prefetching are excluded; hardlink sharing can reduce actual transfer. Ordinary diff output stays unchanged.

`tree` shows a snapshot's Merkle tree with hashes: by default only directories (with their numbers of subdirectories and files); `--files` adds files, `--all` shows the raw structure including directory pages, and `--chunks` adds each file's chunk lists. Give a path to show one directory or file; a file is shown with its chunks, sizes and byte offsets. Inside a mersync directory it uses the installed snapshot and paths relative to the current directory; `--store DIR` reads a store (its latest snapshot by default); `--snapshot` selects a snapshot by hash or named ref. `--depth N` limits directory levels and `--full-hashes` prints whole hashes. `inspect` verifies and describes a single metadata object; chunk bytes are not metadata objects. `diff` lists changes without reading content (`+` added, `~` updated, `-` deleted, `/` marks directories); with `--json` it emits the change-report schema. `gc` only reports unless `--apply` is given, and locks against concurrent publication/downloads. It retains published snapshot roots (`private/retained/`). A synced directory's `metadata.db` keeps only the installed snapshot and the latest export target, including reachable chunk lists; the rest is removed automatically once the cache has doubled since its last cleanup. Retained chunk lists provide local reuse offsets; incomplete caches fall back to re-chunking the installed file. Published source snapshots and comparison metadata have no automatic retention expiry.

## Current limits

Location lookups run in batches of up to 16 concurrent requests, with connection reuse, timeouts, and bounded retries. HTTP/2 multiplexes these requests when supported; HTTP/1.1 also works. Nearby chunks are combined into ranges; disjoint ranges in one pack use multipart requests, with fallback to single ranges. At most four pack requests run concurrently, each bounded to 16 ranges and 16 MiB of requested bytes. Directory and chunk-tree metadata prefetch also uses batched lookup. Debug logs show the negotiated HTTP version. Changed files are reconstructed in full, reusing chunks from their installed predecessor; unchanged files retain their inode through temporary hardlinks. Cross-file chunk reuse, reflinks and whole-tree atomic installation are not implemented. JSON is used for reports and named references; snapshot metadata remains canonical CBOR. Per-record database checkpoint APIs, signatures, automatic retention expiry, and client adoption of unmanaged files are future work. POSIX permissions other than executable bits, ownership, ACLs and xattrs are not preserved.

See [DESIGN.md](DESIGN.md) for exact schemas and Buzhash constants, [SPEC.md](SPEC.md) for requirements, and [docs/benchmarks.md](docs/benchmarks.md) for the benchmark runner and validation limits.

For publishing performance measurements, run `cargo bench -p mersync-publisher --bench hashing`.
It separates hashing, chunking, durable object writes and complete publishing; see [benchmark instructions and performance review](docs/benchmarks.md#publishing-and-hashing-benchmark).

Publishing appends new objects to one pack per publication while preserving object hashes. Every object is durable before its snapshot reference is published.
