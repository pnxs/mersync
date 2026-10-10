# mersync — Rust Implementation Specification

## 1. Objective

Build a generic, efficient, versioned file-tree synchronization system in Rust for Linux appliances. A publisher writes immutable snapshots identified by a root hash to a filesystem store. An ordinary static HTTP server, such as nginx, serves that store; no mersync server process is required. A client can synchronize from any locally installed snapshot to any retained server snapshot, downloading only missing metadata and content chunks. Files may include partitioned Parquet datasets, but the synchronization engine MUST remain format-agnostic.

Primary goals: minimize network traffic and HTTP requests, bound client RAM, support interrupted transfers, ensure crash-safe activation, and keep the client binary and dependency footprint modest. Favor simplicity over speculative optimization.

## 2. Scope and non-goals

MVP supports regular files, directories, executable bits and basic timestamps if enabled; add symlinks only after validating safe handling. Preserve paths, file bytes, selected metadata, and source hardlink relationships within the published tree. Keep identical independent files independent. Exclude ownership, ACLs, xattrs, device nodes, sockets, live writable database snapshots, FUSE, Parquet-specific processing, binary in-place patching, remote writes by clients, and server-side on-demand delta generation.

The producer MUST publish a consistent input tree: either quiesce writes, use a filesystem snapshot, or otherwise guarantee files do not change during publication. Reject changed files detected during scanning.

## 3. Repository layout

Rust workspace:
- `crates/core`: versioned types, canonical encoding, hashing, validation, Merkle traversal.
- `crates/chunker`: streaming Buzhash content-defined chunking.
- `crates/store`: immutable object store, filesystem implementation, cache, atomic writes.
- `crates/publisher`: snapshot generation and publishing.
- `crates/transport`: HTTP client for retrieving refs and immutable objects from a static HTTP server.
- `crates/sync`: planning, download, resume, materialization, activation, cleanup.
- `crates/cli`: `mersync` CLI (publish, sync, status, verify, gc, diff).

Use stable Rust; minimize dependencies. Prefer `blake3`, `serde`, `ciborium` or another CBOR implementation with explicit canonical serialization checks, `tokio`, `reqwest`, `clap`, `thiserror`, `tracing`. Do not assume a library's default CBOR serialization is canonical.

## 4. Content addressing and canonical encoding

- Object IDs are 32-byte BLAKE3 digests, displayed as lowercase hex.
- Hash `domain_tag || canonical_encoded_payload` for metadata objects; hash raw bytes with a separate domain tag for content chunks. Domain separation prevents type confusion.
- Define a **strict deterministic CBOR profile**: definite lengths only, integer map keys in sorted order, shortest integer encoding, no floats, no duplicate keys, no unknown mandatory fields, no indefinite lengths, no ambiguous Unicode normalization. Byte strings for hashes; byte strings for raw POSIX names if non-UTF-8 names are supported. Version all schema types.
- Verify canonical bytes and object digest on receipt before accepting objects.
- Object types: `Directory`, `File`, `ChunkListNode`, `DataChunk`, `Snapshot`.
- Every object stores or implies a type and schema version; reject unknown versions. Use explicit length limits and depth limits when decoding untrusted metadata.
- Hardlink groups are committed into directory entries using their smallest root-relative member path as a deterministic anchor; do not serialize machine-specific inode numbers. Snapshot and linked-directory metadata use schema v2 while ordinary metadata retains v1. Support existing snapshots; old clients must reject v2 snapshots.
- The snapshot root hash identifies a `Snapshot` object containing the root directory hash and relevant format parameters; this commits to the complete tree. Snapshots are immutable.

## 5. Merkle filesystem model

- Directory objects contain deterministic, lexicographically sorted entries `(name, kind, child_hash, metadata)`; directory entries can be grouped into hierarchical pages when large. Directory metadata must be committed into the hash.
- File objects contain `(file_size, file_digest, chunker_id, chunk_tree_root, selected_metadata)`.
- Chunk list leaves contain ordered `(chunk_hash, length)` records; internal nodes contain `(child_hash, cumulative_byte_length, chunk_count)`. Use bounded fanout (e.g. 128) and deterministic grouping. Avoid an entire million-chunk list in memory.
- The source directory hierarchy defines the Merkle tree: each directory references its immediate files and subdirectories by hash, including empty directories. Build hashes bottom-up; a change affects the corresponding file/directory and its ancestors, while unrelated subtrees retain their hashes. Large-directory pages extend this hierarchy without changing logical paths.
- Compare the root directory hashes referenced by the two Snapshots. Equal directory hashes skip the whole subtree without fetching its descendants. For changed directories, merge their sorted entries by name and recurse only into changed child directories. Enumerating an entirely added or removed subtree requires its metadata, but never requires downloading its old file content.
- Emit deterministic ADD, UPDATE, and DELETE records with relative path and entry kind. Include old/new object IDs as applicable; added/updated file records also include target size and file digest. Renames are DELETE plus ADD in v1. Kind changes are DELETE of the old entry/subtree plus ADD of the new entry/subtree. Expand removed directories into explicit records for their descendant files and directories. Bound memory by streaming records rather than accumulating the entire change list.
- If a file is unchanged, do not fetch its chunk tree. If changed, compare chunk-tree nodes when possible and check local object-store presence before downloading any data.
- NOTE: ordinal fixed-fanout chunk trees may cascade changes after insertions. In MVP this is acceptable; benchmark it. A stable content-defined hierarchy can be a later enhancement.

## 6. Streaming Buzhash chunking

Implement rolling Buzhash with a fixed published 256-entry table of pseudorandom 64-bit constants, a 64-byte window, and a documented rolling recurrence. Implementations may skip computation that cannot affect a boundary, but must produce exactly the boundaries of the byte-at-a-time recurrence. The table and algorithm are part of the versioned wire format; changing either creates a new chunker ID.

Default target average chunk size: 64 KiB; minimum 16 KiB; maximum 256 KiB. Make these configurable at publication time, with validated limits, and persist them in file metadata. After minimum size, create a boundary when `(rolling_hash & ((1 << mask_bits) - 1)) == 0`; force a boundary at maximum size. Finalize the trailing chunk. Define explicitly whether the rolling window resets at boundaries (choose and document; default: continuous rolling state across the file) and include that rule in the chunker version.

Process files as streams; never load entire files into RAM. Content chunks are immutable and identified by their BLAKE3 digest. Provide deterministic test vectors and tests for one-byte insertion/deletion, chunk size bounds, empty files, and identical input determinism.

## 7. Immutable object store

Layout v1 (one file per object):
```
v1/objects/<first-two-hex>/<remaining-hex>
v1/refs/latest           # atomic published pointer: lowercase root hash + newline
```

Layout v2 (packs; the default for new stores):
```
v2/refs/latest           # atomic published pointer: lowercase root hash + newline
v2/refs/indexes          # live index IDs, one lowercase hash + newline each, sorted
v2/packs/<pack>.pack     # concatenated object bytes; <pack> = BLAKE3("mersync\0pack\0v2\0" || bytes)
v2/packs/<index>.idx     # object locations; <index> = object-style hash with tag "pack-index"
```

- A store has exactly one layout. Object IDs, canonical encodings and snapshot roots are identical in both, so the same source publishes the same root to either layout.
- v2 index: `"MSYNCIX2" | pack count u32 | (pack ID, pack length u64)* | entry count u64 | (object ID, pack ordinal u32, offset u64, length u32)*`, big-endian, with packs and entries strictly sorted by ID. Reject a wrong name, a malformed table, a zero or oversized length, or a range outside the pack. At most 1,048,576 entries per index and per pack, and at most 1 GiB per pack.
- v2 publication order: fsync the pack and rename it to its content name; write and fsync the index; fsync `v2/packs`; atomically replace `v2/refs/indexes`; then write the retained root and `latest`. Indexes below 65,536 entries are merged in tiers: when eight share a tier (`floor(log8(entries))`), they are replaced by one index. Pack bytes are never copied for this. Merged indexes are deleted after the new list is durable.
- v2 GC rewrites packs that contain unreachable objects, consolidates once 16 packs hold less than 64 MiB each, publishes a fresh index set, and only then deletes unreferenced packs and indexes.
- The store directory is the HTTP document root. Snapshot objects use the same sharded object paths as all other objects; no separate snapshot endpoint or dynamic URL rewriting is required. Keep temporary files, locks, journals, and private state outside the served `v1/` tree, and disable directory listings.
- Writes: stream to a unique temp file, hash while writing, fsync temp file, atomic rename/link into place, fsync containing directory where required.
- Never overwrite a different existing object at the same hash. By default, publishers read existing objects back and compare their bytes before reuse. An explicit fast mode accepts an existing object whose stored length matches; it cannot detect same-length corruption.
- Bound concurrent downloads and open file descriptors.
- Maintain a persistent cache of verified metadata only on clients. Content chunks belong in the publisher store and installed files, never in a redundant client cache. Client metadata and retained/pending roots reside in `.mersync/metadata.db` (SQLite), with no per-object cache files. Metadata is rehashed on use. Legacy client caches migrate transactionally before removal; published stores retain the layout above.
- Implement mark-and-sweep GC only after reachability is defined. Protect all retained snapshot roots and active/in-progress client roots. Use locking or a generation-based protocol so GC cannot delete objects being published or downloaded.
- Optional storage compression is deferred: avoid confusing compressed transport bytes with canonical chunk identity.

## 8. HTTP protocol v1

The protocol consists exclusively of static files retrieved with GET (and optionally HEAD). Configure nginx or another static HTTP server with the published store as its document root. No application server, POST requests, server-side computation, or batching endpoint is required.

Paths relative to the source base URL:
```
GET v1/refs/latest                              -> 64 lowercase hex characters + newline
GET v1/objects/{first-two-hex}/{remaining-hex}    -> immutable object bytes (including Snapshot)
```

Layout v2:
```
GET v2/refs/latest                              -> 64 lowercase hex characters + newline
GET v2/refs/indexes                             -> index list (revalidate like latest)
GET v2/packs/{index}.idx                        -> immutable index
GET v2/packs/{pack}.pack  Range: bytes=a-b      -> 206 with exactly those bytes
```

- Clients detect the layout by requesting `v2/refs/indexes` (404 means v1). v2 hosts must support single byte-range requests; a 200 response to a range request is an error. Clients cache index entries as metadata, fetch only indexes they have not seen, and forget unlisted ones. If an index or pack returns 404 (merged or collected meanwhile), they reload the list and relocate the object, with a bounded number of reloads.
- Clients may coalesce objects of one pack into a single range when the gaps between them are at most 16 KiB and the range is at most 16 MiB. Every object taken from a coalesced response is verified like an individual download before use.
- Derive an object path by splitting its 64-character lowercase hex ID after the first two characters. Retrieve the target Snapshot through this same object path. Serve bytes exactly as stored, with no format conversion.
- The source URL identifies the store root and may include a path prefix; normalize it as a directory URL before appending the relative paths above.
- HTTPS in production; allow plain HTTP only in explicit test/local mode.
- Validate ref syntax, content lengths when supplied, object size limits, and object digests. Apply request timeouts and retries with exponential backoff and jitter; treat 404 as an unavailable ref/object with a clear error.
- Use HTTP/2 multiplexing when supported by the host; HTTP/1.1 must also work. Keep requests concurrent but bounded.
- Configure immutable object, pack and index responses with long-lived caching (e.g. `Cache-Control: public, max-age=31536000, immutable`). Configure refs, including `v2/refs/indexes`, for revalidation (e.g. `Cache-Control: no-cache`); ETags and conditional GET are optional host features. The client must not require custom response headers or dynamic endpoints.
- Snapshot objects and chunks must remain accessible while their published snapshot is retained.
- A `latest` ref may advance during sync; the client pins the resolved target hash and MUST NOT silently switch target mid-run.
- Snapshot root hashes provide integrity against corruption, NOT authenticity. Provide a trust mechanism (e.g. Ed25519 signatures over snapshot root and metadata, pinned public key) before production deployment; HTTPS alone does not secure a compromised origin.

## 9. Client synchronization algorithm

Inputs: source URL, target root hash or `latest`, local active root, local cache path, output directory.

1. Resolve and pin target snapshot root.
2. Validate snapshot object and schema. Reserve `.mersync` at the snapshot root. Verify the installed tree; if the root is identical, exit without content transfer (except when migrating a legacy layout).
3. Traverse target Merkle tree lazily. Compare locally available old nodes where possible; skip matching hashes. Build a bounded work queue for changed files and missing chunks.
4. Query the local metadata store first. Reuse content chunks by validated hash from a changed file's installed predecessor; fetch remaining chunks and stream them into the new file without persisting separate chunk objects.
5. Materialize the target tree into a staging directory within `.mersync`, using temporary hardlinks for unchanged files without mutating their metadata. Materialize each declared source hardlink group once and link its members, including across directories. Split or join groups correctly when topology changes without content changes. Changed files temporarily require old/new content space. Never alter installed files during preparation.
6. Verify each reconstructed file against its declared file digest and length; verify required metadata, completeness and declared hardlink relationships. Reject accidental sharing between independent files and copied members of a declared group.
7. Persist a preparation journal before writing staging files. After verification, mark the journal as installing; move old root entries to backups within `.mersync` and rename staged entries directly into the output. Persist each move. Whole-tree installation is not atomic, and interrupted installation may expose a partial tree until recovery.
8. Verify installed files, retain comparison metadata, and commit the installed hash in `.mersync/root`. Replay interrupted moves using staging/backup presence; replay interrupted cleanup using the committed root marker. `verify` refuses a pending journal.
9. Remove all staging, backups and legacy payload generations after success. Retain metadata only; rollback reconstructs from the installed tree and source snapshot. Migrate old `active`/`generations` layouts and clear legacy content caches automatically, including unchanged-target syncs.

### Incremental export for database importers

Support `sync --mode incremental --from HASH --target HASH_OR_LATEST --changes PATH`. The default `--mode snapshot` uses the full-tree activation algorithm above. Incremental mode produces a change package relative to the explicit baseline; it does not activate a filesystem generation.

- Resolve and pin the target once, then compare baseline and target through their directory Merkle nodes. Baseline metadata must be available locally or from the retained server snapshot; a root hash alone is insufficient. Fail clearly if required baseline metadata is unavailable. Old content chunks are not needed to calculate the changes.
- Download only missing chunks required for ADD/UPDATE files and verify each reconstructed file against its target digest and size. Preserve relative paths in the package. Unchanged files are absent. Metadata-only file updates are reported explicitly; reuse verified local content where available, otherwise fetch the chunks needed to reconstruct the updated file.
- Write a JSON change report with `version`, `from`, `to`, and `changes`, using the records defined in section 5. Use report v2 if either root advertises hardlinks; target file records optionally include the root-relative `hardlink` anchor, with absence meaning independent. Topology-only changes must emit UPDATE even when File IDs are unchanged. Hardlink related payloads inside the package; retain references to unchanged anchors in the report without adding their payloads. DELETE records list removed files and directories; they have no payload and do not delete anything from the consumer's filesystem or database. Directory records describe empty directories and metadata changes as well as additions/deletions. A directory hash changing solely because its descendants changed does not itself emit a directory UPDATE; emit that record only when the directory metadata changes.
- Stage the payload directory and report together in one fresh package directory, and publish that directory only after all payloads and the report are complete and verified. The `--output` path names this new directory; `--changes` must name a report inside it, outside its reserved `files/` payload subtree. Do not merge with a previous package. Payload paths are relative to `files/`. Recovery must not expose an incomplete package as successful.
- Downloading a package does not advance the confirmed application/import checkpoint. Retain the baseline/target comparison metadata independently of payloads so the consumer may delete imported files without losing the ability to calculate later diffs. Define importer metadata roots separately from content-cache roots for GC; incremental mode must permit payload/chunk eviction after successful consumption.

Application-level DB commit and snapshot checkpoint MUST be coordinated in one transaction if stored in the same database; do not claim filesystem rename and DB commit are a single ACID transaction. The database import itself belongs to the caller.

## 10. Resume and failure recovery

- In-progress downloads use temporary files and a journal of verified completed objects. On restart, verify temp files or discard them; never trust partial chunks.
- Idempotent operations: rerunning snapshot sync with `--target HASH` after any interruption must converge to exactly the same tree. Rerunning incremental sync with the same baseline and pinned target must produce the same payloads and change report; an existing completed package is verified before reuse, and conflicting output is an error.
- Failures during download leave active snapshot unchanged.
- Failures during materialization leave active snapshot unchanged.
- Failures during installation can temporarily leave a partial tree. Resume the journal before allowing consumers to use it or reporting successful verification; recovery must converge to the complete recorded target.
- Disk-full, hash mismatch, 404, corrupt metadata, permission failure, path traversal, and server ref changes must have explicit error paths.
- Protect against malicious names (`..`, absolute paths, NUL, separators), symlink traversal, decompression bombs if compression added, integer overflows, oversized metadata, and recursive cycles in a hostile DAG.

## 11. Publisher

- Scan source tree deterministically, preserving relative paths and selected metadata.
- For changed files, stream CDC and reuse existing data chunks by hash.
- Build file chunk trees and directory DAG bottom-up.
- Publish all objects first, then publish Snapshot object, and only then atomically update `latest` ref.
- Do not publish inconsistent snapshots: detect file changes during reads (stat before/after plus digest); recommend a filesystem snapshot for actively written trees.
- Support `publish --source PATH --store PATH` and `diff --store PATH ROOT_A ROOT_B`. Serve the published store with nginx or another static HTTP server configured separately; mersync does not provide a `serve` command.

## 12. CLI

Examples:
```
mersync publish --source ./dataset --store ./repo
mersync init /srv/dataset
cd /srv/dataset
mersync sync --url https://example.invalid --target latest
mersync sync --url file:///absolute/path/to/repo --target latest
mersync status
mersync verify
mersync sync --url https://example.invalid --target latest --state /var/lib/mersync --output /srv/dataset
mersync sync --url https://example.invalid --target <hash> --state /var/lib/mersync --output /srv/dataset
mersync sync --mode incremental --url https://example.invalid --from <baseline-hash> --target latest --state /var/lib/mersync --output ./import-package --changes ./import-package/changes.json
mersync status --state /var/lib/mersync
mersync verify --state /var/lib/mersync
mersync diff --store ./repo <root-a> <root-b>
mersync gc --store ./repo --dry-run
```

The sync examples assume `./repo` is exposed at `https://example.invalid/` by a static HTTP server. Provide a sample nginx configuration in the deployment documentation, including cache rules for objects and refs and restrictions on non-public files.

`init [directory]` creates `.mersync` in the specified directory, defaulting to the current directory. Snapshot `sync`, `status`, and `verify` discover the nearest `.mersync` by walking from the current directory to the filesystem root. The initialized output directory is recorded in `.mersync/output.json`; cache and recovery data remain in `.mersync`. `--state` remains an explicit override for separate state directories. Snapshot `sync --output PATH` defaults to `PATH/.mersync`; `status` and `verify` also accept `--output PATH`. Incremental exports require `--output` and use the discovered state or an explicit `--state`; the package and its state must not overlap.

Emit structured progress and machine-readable JSON output (`--json`) for appliance integration.

## 13. Performance and observability

Metrics per run: target/root hashes, metadata bytes downloaded, chunk bytes downloaded, objects reused, number of HTTP requests, total bytes written, wall-clock duration, number of changed files, peak memory if measurable. Log using `tracing`; no per-chunk info logs by default.

Benchmarks:
- 1,000,000 small files in a directory hierarchy, change 100 files.
- One 1 GiB file with a 1 KiB insertion near the beginning.
- Partitioned Parquet-like immutable files: change 1 of 1,000 partitions.
- Client offline for 30 snapshots; sync directly from old root to newest root.
- Roll back from new root to older retained root.
- 1,000 concurrent clients reading immutable objects from a static server (load test, not unit test).

Do not assert a throughput target without measurement; report bytes transferred and request counts for every benchmark.

## 14. Test and acceptance criteria

- Unit: canonical CBOR round trips and byte determinism; Buzhash test vectors; Merkle root determinism; chunk-tree offsets; path validation.
- Property: reconstructed file equals original for random inputs, including empty and large files; chunk length sums exactly to file length.
- Integration: publish A, publish B after edits/renames/deletes, sync A->B, verify byte-identical tree; sync B->A; sync A->C directly with intermediate B skipped.
- Merkle diff: count metadata requests and prove that equal directory hashes cause no descendant requests; cover empty directories, metadata-only changes, directory deletion, and file/directory kind changes.
- Incremental export: package only ADD/UPDATE files at their relative paths, verify payloads, list all DELETE paths without applying deletions, and omit unchanged files and their content downloads. Cover missing baseline metadata, chunk reuse, package interruption/retry, payload eviction with metadata retained, and ensure export does not advance the confirmed import checkpoint.
- Fault injection: kill client at each major stage, restart, verify no mixed active tree; corrupt one object and require detection; disk full; interrupted HTTP transfer; unavailable objects; server advances latest mid-sync.
- Security: malformed CBOR, oversized objects, invalid hashes, `../` paths, symlink attacks, cyclic references.
- Tests must pass on Linux, `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.

## 15. Implementation milestones (follow in order)

**M1**: Workspace, deterministic CBOR profile, BLAKE3 object IDs, local immutable store, unit tests.

**M2**: Streaming Buzhash chunker, file manifests, hierarchical chunk trees, round-trip tests.

**M3**: Directory Merkle DAG, deterministic publisher, local snapshot diff, 1M-entry synthetic test.

**M4**: HTTP client compatible with ordinary static servers, missing-object downloads, request limits, integrity checks, and integration tests against a static HTTP server.

**M5**: Staging materializer within `.mersync`, direct-tree installation, journal, resume and rollback without retained payload generations; incremental change packages with verified payloads and deletion reports.

**M6**: GC, security hardening, benchmark suite, docs and packaging, including static HTTP hosting configuration.

## 16. Instructions for Codex

Start by reviewing this spec and writing `DESIGN.md` with exact wire schemas, Buzhash constants and recurrence, canonical CBOR test vectors, error taxonomy, snapshot activation layout, and any unresolved decisions. Do not start coding until those choices are recorded. Then implement M1 through M6 in small testable steps. At each milestone, run formatting, clippy, and tests, and summarize changes and known limitations. Prefer correctness, bounded memory, and reproducibility over feature breadth. Do not implement content-aware Parquet logic, FUSE, in-place patching, or a distributed write protocol in v1.
