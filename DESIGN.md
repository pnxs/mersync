# mersync design

## Encoding and identity

Only canonical CBOR is stored and hashed. Implement a small, closed CBOR codec: unsigned and negative integers, byte/text strings, arrays, maps with increasing unsigned integer keys, and null. Definite lengths and shortest encodings are mandatory. Reject other CBOR types, trailing bytes, duplicate/out-of-order keys, unknown fields, invalid UTF-8, and unknown schema versions. Decode limit: 8 MiB/object, 64 encoding levels, bounded collection sizes. Chunk limit: 1 MiB; directory/chunk-tree fanout: 128; tree depth: 256. MVP names are UTF-8 single POSIX components; reject empty, dot/dot-dot, slash, backslash, NUL. Symlinks and special files are rejected.

Metadata maps start with `{0:version, 1:type}`. Schema v1 remains unchanged for snapshots without hardlinks, File objects, ChunkListNodes, and directories/pages without linked entries. Snapshots containing hardlink groups and directories/pages containing linked entries use schema v2. The hash domain remains `v1`; the encoded schema version commits to the hardlink capability. IDs hash `mersync\0<type>\0v1\0 || canonical_payload` using BLAKE3. Data chunks hash `mersync\0data\0v1\0 || bytes`. Complete-file digests hash untagged file bytes. Display IDs as 64 lowercase hex characters. Canonical vectors: unsigned 23 = `17`, 24 = `1818`, 256 = `190100`; empty bytes = `40`; map `{0:1,1:2}` = `a200010102`; reject `1817`, `9f01ff`, `a201020001`.

Wire maps (all fields required, null for optional values):
- Directory, type 1: key 2 metadata, key 3 entries, key 4 page IDs. Each v1 entry is `[name,kind,id]`; each v2 entry is `[name,kind,id,hardlink_anchor_or_null]`, kind 1 directory / 2 file. A v2 leaf/page must contain at least one linked entry; directories cannot be hardlink members. Anchors are safe nonempty root-relative paths with at most 256 components. Entries and pages are mutually exclusive. Page objects are Directory objects with neutral metadata; parent metadata belongs only to the actual directory. Pages preserve sorted entry order, grouped deterministically by 128, recursively when necessary.
- File, type 2: key 2 size, 3 raw file digest, 4 chunk-tree ID (null for empty), 5 chunker parameters, 6 metadata.
- ChunkListNode, type 3: key 2 leaf records `[id,length]`, key 3 branches `[id,total_bytes,total_chunks]`. Exactly one list is populated for nonempty files. Recursive fixed grouping by 128.
- Snapshot, type 4: key 2 root Directory ID, 3 chunker parameters. Schema v2 advertises hardlink relationships in the tree; schema v1 declares all file entries independent. Old clients reject schema v2 immediately. New clients read both versions.
- Metadata: `[executable_bits,mtime_seconds_or_null,mtime_nanos_or_null]`. File materialization uses 0644 plus selected execute bits, directories 0755. Optional timestamps refer to mtime; metadata is committed into the directory/file hash.
- Chunker parameters: `[1,min,max,mask_bits]`, validated 1 <= min <= max <= 1 MiB, mask bits 1..20. Default 16384,262144,16. Version 1 fixes window, table and continuous state.

## Hardlink relationships

Publication first runs a discovery pass that publishes the tree while grouping regular files with multiple filesystem links by (device,inode). Only relationships within the source tree are recorded. Groups with at least two included paths use their lexicographically smallest full relative path as the anchor. Anchors are final only after the whole tree has been seen, so directories containing group members are published a second time with anchors. Link-free subdirectories of those directories reuse their discovery IDs after their directory metadata is compared again. Trees without such groups take a single pass. Neither inode numbers nor external links enter the wire format, keeping snapshots deterministic across filesystems. The second pass rechecks each member's identity, size, mtime, ctime and link count, and refuses changed, missing or new members. A shared source inode is read and chunked once. Discovery memory is proportional to paths with multiple source links plus link-free subdirectories of revisited directories, rather than all ordinary files.

Staging tracks the first materialized file per group and hardlinks further members across directories and pages. Require an identical File ID for all members. Reuse an installed inode only when both its File ID and group anchor match the target entry; copy/reconstruct files whose group identity changes so splits do not retain unintended sharing. Identical independent File IDs do not imply hardlinks. Verification tracks declared group identity and actual device/inode identity, checks canonical anchors and at least two members, and rejects independent paths sharing an inode or group members using separate inodes. External inode aliases are irrelevant to the snapshot. Verification indexes files with multiple links and declared groups in memory.

Diff compares group anchors as well as File IDs and emits topology-only UPDATE records. JSON reports retain v1 for two v1 snapshots; if either snapshot has hardlinks they use v2 and optionally add `hardlink` to target file records. Absence means independent. Package payload members from one target group share an inode, but an unchanged target anchor need not have a payload. The report retains that reference for the importing caller. Verify package topology among included files without requiring all target group members to be included. Validate advertised target groups from metadata before export. Republish legacy snapshots to capture relationships; old hashes alone cannot recover source topology.

## Buzhash

Use a 64-byte rolling window and continuous state across chunks. On every byte b, rotate h left by one and XOR table[b]. Once window is full, also XOR rotate_left(table[outgoing],64 mod 64), i.e. table[outgoing]. Replace outgoing byte. Before window is full, only rotate/XOR incoming. Cut after min when low mask_bits are zero, or at max. Final short tail allowed; empty files have no chunks. The following fixed table is generated once by SplitMix64 with initial state 0x6d657273796e6301, increment 0x9e3779b97f4a7c15, multipliers 0xbf58476d1ce4e5b9 and 0x94d049bb133111eb (all wrapping u64); the literal values below define the wire version.

```text
9887cd900d9fe17a, 8c507c150757e59f, d8f94f9c6753ddc6, b3e0f11f93ad06cc
72143b83b2ebf9c3, 1c92c4dc55f74433, 1315f6e9a809a50d, d0dfe8af0d2399d3
e67158e2e9f38960, 91cf1c143ad2c971, 3d9fe5ec3c99117c, 7d0b41207ff4a132
9b0f523116f93317, f54d00b7797288a5, 89661b17f415b999, 7c99318e8f97922d
600c8d561165adc6, dfa31bebaedbec21, 6f3c5a044c0a2abb, fe9b3ddfe00e7455
b7c83416285875a1, 66a97637c1a2cd4c, 7fbcfb1657a3f774, 82360de124f03922
34721e8bfeedbebb, c2ed492f03ac8baa, b94e2971a120e4b0, b1543f73f097bdaa
db683d1bb4e7d34c, dee7075b16f3f689, 93f5e9eb33369e94, 3eaed91abb9598eb
afc2fbf5f716dca9, ef877cbd76a39015, fac264412ffe2a9d, ed98db6fbba28c5e
97bca07eae05534b, 8faf9da650ee7425, b580483ee3fa89dc, 9bdd4190807c6ad9
867690fba46194fe, 348bd2eb46b1a4fb, 6c8d7dd6f8c07423, bd3c72dc5312ba55
d877ce84b9566cba, 3bf401b3477cf010, c7ea68eb967c9c13, 5d52f1ec8e992349
a61a7514342d0116, d46ae21e642b4f15, 16b8f050e39676e6, 180dabcdbdb27534
419d185fb91d85b5, e86cf6be25480be8, 26fc33e9ffa802fc, a7bbd2a9e5dd7417
04bb24c148bb97e8, 3ee2f33938897374, b2ea640a4047c248, 52c39211ac31217c
5a4a9fa70f193d94, 794a80ff0420947e, 6e0f87d7af3627a3, 45d34d1e27bf04a8
ef1c14e9864d216f, 5af8d69782af2e1d, 5eece1a4bfe1bf1a, ced4ae17a77463a1
dbd42553dca5f32b, e2f0fff6d438d8a6, ee5a18dfdd6ee6ec, 5193e5791c231b69
fe40ca2058eeb4b2, d267ea24a718cf9f, 9ebb3959e0511b37, 6792b717de01cdb3
a12073d8ccb076d2, cd2bad3728baf391, c5681492254830b4, 729b34b779d7ff78
a9d1d41c4290c44b, 91a14bfd969aabde, c9f0f915d7dc0ccc, 0f52a02ebb488470
b5efe7b6d353817b, 9ee23d971029a01b, 8fd6316095047e94, 45cb9ed35c0f3124
95976d94e3d4acaa, bd3456eab9407ea0, a88e886803da1809, 35e21c2674bce9b7
b8ae6858e93bb19a, 2292dad422967178, 18eb6e663014217d, 86bb278f0d3111a5
cb6035918fd9b54c, bed5f70e75276d55, 81d1cf5158ceb9b6, e3af401c9ea78a3e
f74b2c9b9481fd42, ff5a67a77e1b19a6, ce399ac4993edc09, b0f8331d74c6f1f8
be80dd587d9a2ee0, bffc7877b1f18f4d, d839ee66beb77057, 57e008f735a44635
8443a2ddb8ae514e, 1a6a5c1cf3eab529, db54268a78d13ab1, dd57e769b60a14c2
d177917df9cc4d43, defc9e0bd01293eb, 6781031042187599, 129c018e22e3bd6e
cee61def0cfc4a0d, e51b482ceca61cd9, 3b7189e3cda1c187, ec4030282f2644ff
c670951c989a72e8, 107adad5891ebd53, 7ee215da3de9009b, 57f5a8f5c82625b3
449b760f78a19d0d, f2caf481ae8145a3, 7ee185b20c8ce5ac, 228de5f17ef65a54
9387db07b8c7bbd2, 425c641ec41e9a32, cc945c741ffae605, 2a78b29419c28cdc
3e804af983b44581, eae446e81b7c5b9f, 95c28e13d0715818, 47e0d244e8e3d02b
743502e34abeabe5, 508f561028e5bf96, a8b089a2499c18f3, 90b27f02fac9e06e
a17e8ef76caaebab, f329f04c58e0da93, fda777416b004912, a7a7056e008a5753
0670e5a7e319dfd5, dfc42b1e118abec8, 6b9a09f7bd19ee81, d6158ead9221d360
26b5af0dfff40ae9, 849b41e838c72344, 9211775a274bb4be, a1f279a904956ddd
fbd931171df64271, cde88d06bbea8594, 035453b15dcf6ead, d4eaada66aa02bd8
cf2156ad8e59093c, c2d079f9a07afb41, 6be585f25cb3e41d, 40d51f83cc52ced9
ac5cf1c89c00b1da, cbacdd4a7cb3e006, 9b222b0787584cb4, 6132ba9d4076e3b8
402f915dc0ae2d34, 0d1e737d9d4f8902, ed47462480853cca, 70f053a9cb0cfd0c
b27328e505b25f30, 3e405705cba93a65, 90fbe65bb53d391b, ae09d2d36dbe5c23
1b793f58043d29b4, 3cf91de6fe1964d7, 22b308ebd56afa31, 0aa99e4c98f02585
68f3f8a920d411ff, ea355e341dd974a7, f4019a972678be07, ecf776e0bcfbb62d
aec89aa37c4f834b, fc50319695c84877, 92a4ac8f94ee4750, 8bb40d4ea296b3f4
0af05a29a239edc1, 1339d56c6a136ef5, de6623a18cae7c02, 5fec199acbc193c5
075089574dcc9ab5, 4e138ea0b1ce7109, 5ae2c3797bb2708b, 59e3da91e2f4e6a8
21dbaccd1908e9d4, f7cd37a0b72c1ce4, e21bcf01853eaf9a, 566de3c28daccfa2
d8a47d16883976ab, 1ca250c4673deda4, a64259d972dd317d, a6a88b77dc121bf3
ceac46ce39741c23, 7b82d41d358bc0ab, 71af8adb11d4e94e, e0800600cadcab4d
43756171edd61230, a4800b6926edf6fb, dd3a602038e188c5, 9f6a049de6cf03b2
fb73421bf9278616, 2d20a5cf2ccebd42, d1f2e60a291ac57c, 5944bac4b97734e3
2a372419f4a8e6fd, 7f01d069ddeb38d3, 7fe1467e16101c81, f8136983c5801323
fc0664a1cda095ec, c73bc4453339e431, dd90b4bc7d0a3bd0, af240b3b3bcc81e8
7aebd2ec3f85e01d, ed97fb48bff6a32c, 788907aeb0a136ab, 962b005bd3829fc0
dbbc41741bb864b7, c7dba9c55c513bfe, b7adc6dd1051753b, a15e6ad1f195cb32
c14a1869b2b136fe, 401a324ea1b5b458, 5c913fede2509eea, 0e9a65c47df60e61
f303ab057d0ab926, 06ad8c395d3b95d9, 137ce6eaa411fba5, 3dd01659acde565c
67931fafb9d5dedf, b444ef77f4d0b81b, 000aa1c0f3992818, fee28fe188c89e3b
991523ba8f942edf, e8f8bc62841b61c9, a9536c8ce296ff78, b0cecaa099f2875f
e61aa9abeaa5cc87, e992b064f68f939b, 32a0acb0d5807c77, 8c92cd3376577f71
4940f9230a878a41, 7682b1194ee38828, cf245eb57673ae5a, e6fe3093cc833e48
a6a3ac085746c764, f981d54cb06359ea, 9928ea0a11fa0af3, 343223c08c0b7a9d
```

## Publication, traversal and bounds

Store layout v1 keeps public data under `v1/objects/xx/rest` and `v1/refs/latest` (hash plus LF). Private temp/lock/retention data lives outside the public tree. Objects are written before the Snapshot and latest. Publisher objects are staged in bounded batches of 2048. A pool of 4–16 workers (the CPU count, clamped) fsyncs each file before it is installed with `renameat2(RENAME_NOREPLACE)`, falling back to link and unlink. Installation never replaces an existing object. Changed object-prefix directories are then fsynced, followed by their parent directory to persist new prefixes. Only after these barriers succeed may retained/latest refs be published. Standalone store writes remain immediately durable. Cancelled batches discard uninstalled staging; completed batches may leave durable GC-eligible orphans.

Store layout v2 is described in SPEC.md §7. Its publisher keeps a derived lookup table, `private/index.db` (SQLite in WAL mode), which maps object IDs to pack locations. The table records which index files it covers. Whenever that set differs from `v2/refs/indexes`, it is rebuilt from the idx files, and GC clears the set before it moves locations. A publication batch appends to one temporary pack (`private/tmp`) and installs it when a reference is published or a pack bound is reached. A standalone write is published as a one-object pack. Existing objects are checked through the table: full verification reads the pack range back, fast verification compares lengths. Both layouts check pending batch objects the same way. Serialize writers/GC through store locking. Producer must quiesce the source; compare opened-file metadata before/after streaming and reject changes. Reject overlapping source/store paths.

Files stream through CDC with a buffer of four maximum-size chunks plus one read. The chunker skips the rolling state for bytes below a chunk's minimum length and primes it from the preceding 64 bytes, which reproduces the continuous recurrence exactly. Files of 4 MiB or more compute their whole-file digest on a second thread. Chunk lists and directory lists are built in bounded pages. Directories with fewer than 4096 entries are sorted in memory; larger ones use disk spill runs with bounded merge fanout. Traverse pages lazily; compare equal directory IDs before loading children. Emit ADD/UPDATE/DELETE records as a stream to disk. Expand removed subtrees using old metadata only. Renames/kind changes use delete/add. Directory UPDATE records reflect its own metadata changes, not descendant-only hash changes.

## Sources and trust

Local `file://` directory URLs read the same `v1/` or `v2/` paths directly from a published store, without creating or modifying source files. v2 sources are read with positioned reads instead of HTTP ranges. URL decoding supports percent-encoded paths; non-local hosts, credentials, queries and fragments are rejected. Bounded reads, object verification, destination caching, retention and pending-root tracking are shared with HTTP sync. Local reads do not increment the HTTP request count.

GET static relative paths only. HTTPS by default; explicit --allow-http for local/test origins. Pin latest once. Verify each object before caching; bound response body reads. Sequential requests initially establish correctness with a concurrency bound of one; parallel scheduling is a measured optimization. Retry connection errors/408/429/5xx with bounded exponential backoff and jitter. Plain 404 is a missing-object error. HTTP/1.1 and HTTP/2 both supported by the client. No custom server needed. Root integrity alone is not authenticity: production callers must obtain a trusted target hash through an authenticated out-of-band channel; signature-envelope format remains a future extension.

## Activation and export

State defaults to the output's `.mersync/`, initialized with `mersync init [directory]`. CLI discovery walks the current directory and its parents, selecting the nearest `.mersync/`. State contains `metadata.db` (SQLite, metadata only, indexed by object hash, plus retained/pending roots), `output.json` (absolute output path), `lock`, `metadata.lock`, and a pending `journal.json`; explicit separate state paths remain supported. The installed hash lives in `.mersync/root`. Payload files live directly in the output, which has no other tool-owned root entries. A snapshot with a root entry named `.mersync` is rejected.

Before an update, verify the installed tree. Build a staging tree in `.mersync/`: unchanged files are hardlinked without changing their metadata, while changed files are reconstructed and verified. Index the old chunk manifest of one changed file at a time, mapping chunk IDs to offsets in its installed predecessor. Read and hash-check reusable chunks there, fetching remaining chunks from the source. Content chunks are never persisted separately. Unchanged hardlinks consume no additional payload blocks; old/new changed file contents coexist temporarily.

The fsynced journal records target, previous root, staging name, legacy layout flag and phase. Preparation failures leave installed files unchanged and staging can be discarded on retry. Once the journal enters installation, move previous root entries to a private backup directory, then rename staged root entries into the output, fsyncing both source and destination parents after each move. Verify the installed target, retain its comparison metadata, and commit `.mersync/root`. Remove backups, staging and journal after the marker is durable. Interrupted installation is replayed using backup/staging presence; interrupted cleanup is replayed using the committed marker. The multi-entry installation is not atomic, so consumers requiring a consistent tree must pause during it. Verify refuses a pending journal at the CLI boundary.

Legacy `active`/`generations` outputs are verified and used as the installed predecessor. Their tool-owned root entries are backed up during installation and removed after commit, even when the target hash is unchanged. No payload generations remain for rollback; an older target is reconstructed using the installed tree and retained source objects. Writers to a given output/state are serialized through locks within `.mersync/` and the cache. Existing unmanaged output files are rejected. Verify checks files directly under the output, excluding only the reserved root `.mersync/`.

Incremental export: explicit --from snapshot hash, pinned --target. Output is a new package containing `files/<relative-path>` for ADD/UPDATE files and a JSON report outside files/. Stage both on the same filesystem and rename package after verification. Report `{version:1,from,to,changes:[...]}`; record `{operation,path,kind,old,new,size,digest}`, optional fields null. Export records deletions without applying them. Never advance application checkpoint on download. Retain baseline/target metadata privately for subsequent diff; permit payload/chunk eviction independently. Database imports and checkpoint transactions remain caller-owned.

## Errors, GC, tests and unresolved decisions

Typed errors: IO, invalid encoding/schema/hash/path/limits, source changed, missing object/ref, HTTP failure, conflicting output, unavailable baseline, integrity mismatch, lock busy. Preserve source context. Disk-full/permission failures propagate without activation.

Retain published snapshot refs and client/pending journal/import metadata roots. Publisher GC marks metadata and content from published roots; client roots pin metadata only. Client metadata and references are stored in SQLite tables `objects(id,bytes)` and `refs(kind,id)`, using WAL journaling with NORMAL synchronous mode. A crash can lose recent cache entries but not corrupt the database. Every cached object is rehashed when it is read, and one that fails is discarded and fetched again. For v2 sources, `pack_indexes(id)` and `pack_objects(id,idx,pack,offset,length)` cache validated index entries (schema version 2). Content bytes are never stored there. Objects that arrive inside coalesced prefetch ranges are held in memory only (at most 64 MiB, oldest dropped first) and are verified when used. Canonical metadata is hash-checked on insertion and reading. Client GC traverses retained roots in memory, deletes unreachable metadata in a transaction and compacts the database when objects were removed. Legacy `cache/` migration validates objects, discards valid raw chunks, imports metadata and references in one durable transaction, then removes the old directory; interrupted migration can repeat safely. A separate metadata writer lock protects migration, sync and GC. Do not collect during an in-progress sync. Published source roots and comparison metadata have no automatic retention expiry; installed payloads have no historical retention.

Validate canonical vectors, deterministic roots/chunks, empty files, randomized reconstruction, insertion/deletion reuse, page boundaries, direct A->C and rollback, static HTTP, incremental deletion/kind changes, no requests into unchanged subtrees, corrupt/truncated metadata/content, interrupted staging/activation/package publication. Benchmarks include million-file trees and large-file insertion and report actual requests/bytes/time; no unmeasured throughput claims.

Deferred: non-UTF-8 names, symlinks, compression, signatures, parallel downloads, automatic retention policies, native Git input. JSON is inspection/report output, not a second wire encoding. Per-record database checkpoints and rebuilding state from DB records require an application integration API and are not part of the initial filesystem CLI.
