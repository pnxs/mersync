# Benchmarks and validation

Build `cargo build --release --locked`, then run:

```sh
python3 scripts/benchmark.py > benchmark-smoke.jsonl
python3 scripts/benchmark.py --full > benchmark-full.jsonl
python3 scripts/benchmark.py --full --clients 1000 > benchmark-load.jsonl
```

The smoke run uses 1000 small files and a 16 MiB file. Full mode uses 1,000,000 files in a directory hierarchy and a 1 GiB file. Both edit 100 small files, insert 1 KiB near the beginning of the large file, change one of 1000 format-agnostic partitions, skip 30 snapshots, roll back, and export an incremental package. Output includes per-run HTTP requests, metadata/content/prefetch bytes, cache reuse events, bytes written and elapsed time. Publish operations have zero HTTP requests. Results depend on storage, filesystem and server; no throughput target is asserted.

The optional concurrent-reader case measures static ref retrieval only, using Python's test host. Use nginx and representative object requests for production load assessment; a 1000-client full synchronization load test is not yet included. Full benchmarks are intentionally opt-in because they create many files and substantial disk traffic. Peak client RSS is not measured by the runner yet; use `/usr/bin/time -v` around representative CLI runs.

Automated tests cover canonical encoding vectors/malformed inputs, deterministic chunking, insertion/deletion chunk reuse, random reconstruction, paged directories, A->C synchronization, rollback, executable bits/mtime, corruption, unexpected files, symlink rejection, interrupted HTTP responses, missing objects, ref changes during sync, change-only packages/deletion records, package retry/conflicts, process termination during materialization, recovery journals, locking and GC.

Remaining fault-validation work: power loss at every fsync/rename boundary, real disk-full and permission-failure injection, and a production-sized concurrent sync load test. These are not claimed as validated by the unit/integration suite.

## Publishing and hashing benchmark

Run the isolated release benchmark (JSONL goes to stdout):

```sh
cargo bench -p mersync-publisher --bench hashing > hashing.jsonl
MERSYNC_BENCH_MIB=256 MERSYNC_BENCH_FILES=2000 MERSYNC_BENCH_ITERATIONS=5 \
  cargo bench -p mersync-publisher --bench hashing > hashing-large.jsonl
# Optionally also publish a real, quiescent source to temporary stores:
MERSYNC_BENCH_SOURCE=/absolute/path/to/source \
  cargo bench -p mersync-publisher --bench hashing > hashing-source.jsonl
```

Defaults: 32 MiB of deterministic random data, 250 distinct 1 KiB files, three repetitions. It measures whole-file BLAKE3 in memory; content-defined chunking alone; chunking with both chunk and whole-file hashes; buffered file reads; new chunk writes (standalone one-object packs and one batched pack) and verified existing-object reads; and complete publishing into fresh and existing stores. Existing-store publishing is measured with full and fast verification (`-fast` cases). Publishing workloads include a large file, small files, eight identical independent copies, and eight source hardlinks. Roots must match across repeats. Fixture creation, store initialization and cleanup are excluded from timed regions; publication includes its locks, hardlink discovery, hashing, metadata construction, durable writes and final published reference.

A fresh store has no objects; this **does not mean a cold OS page cache**. Source fixtures are freshly written and typically cached. The object-write case uses 16 distinct 64 KiB chunks (1 MiB total). Large/copy/hardlink rates use logical source bytes, so hardlink throughput reflects reading one inode for eight names, rather than physically hashing eight copies. Small-file rates are best compared as files/second. Custom-source rows leave byte/file rates null because their sizes are not surveyed separately. Configuration and chunk-distribution records accompany the measurements. The memory stages have no filesystem durability cost and cannot be treated as publishing throughput or subtracted to obtain exact phase timings.

`TMPDIR` selects the temporary filesystem; use the source/store filesystem you want to measure. Bigger runs require proportionally more memory and temporary disk space. Do not run other write-heavy tests concurrently. The benchmark rejects zero settings and changed snapshot roots; it intentionally skips execution in debug builds. These are timing measurements, not performance assertions in the test suite.

## Measurement history

The historical measurements below use development labels “v1” for the removed loose-object prototype and “v2” for the pack prototype. These labels and recorded JSONL case names are preserved as measurement provenance; they do not describe supported formats. The current and only store format is the pack-based `v1/` layout described in SPEC.md. Historical `--format` commands below are no longer supported.

### Measured smoke run (2026-10-08)

Historical measurements of the former client with a persistent content cache and retained payload generations: release binary, local Python static host, 1000 small files and a 16 MiB streamed random file. They do not describe the current direct-tree client with metadata-only caching.

| Scenario | HTTP requests | Metadata bytes | Chunk bytes |
|---|---:|---:|---:|
| Change 100 small files | 306 | 20,310 | 1,090 |
| Insert 1 KiB into 16 MiB file, populated cache | 8 | 5,442 | 38,392 |
| Change 1 of 1000 partitions | 9 | 7,024 | 1,024 |
| Skip 30 snapshots | 7 | 489 | 2 |
| Roll back to retained generation | 0 | 0 | 0 |

In that run, incremental export from a fresh cache fetched the entire changed 16 MiB file (16,778,240 content bytes). The current client reuses chunks from the installed predecessor of a changed file and preserves unchanged file inodes through temporary hardlinks. It retains metadata only and reconstructs rollbacks without historical payload generations. Its automated local-store test checks that a 2 MiB file insertion transfers under half the file size, that persisted cache objects are all metadata totaling under 1% of the payload size in that fixture, and that staging/backups are removed after success. These fixture thresholds are not general bounds for datasets with many small files.

The full filesystem million-file / 1 GiB benchmark and 1000-client load run have not been executed. A generated million-file hierarchy is exercised in the automated scale test, with only 100 changed files and no content retrieval.

### Initial publisher performance review

Before the optimization below, the source review identified these costs, in priority order:

1. **New-object durability.** `Store::put` hashes a content chunk, writes a temporary object, fsyncs it, installs it with a hardlink, removes the temporary name, and fsyncs the object-prefix directory. Publishing performs this for every new chunk and metadata object; final retained/latest refs also use durable writes. Small files often need separate data, chunk-list and file objects. This serial per-object cost can dwarf hashing. A future optimization should batch directory durability or introduce packed publisher objects while preserving the requirement that all referenced objects are durable before publishing a root. Removing fsync calls without a crash-consistency design would change guarantees. The client's `metadata.db` does not change the publisher's object storage.
2. **Republishing unchanged content.** Every independent file is reread and rechunked. Existing objects are read in full and compared with candidate bytes before reuse, adding store-side reads. There is no persistent publisher index of previously processed source files. Source hardlinks are an exception: their content is hashed once per group. Independent equal-content files still need independent source reads.
3. **Chunking CPU.** The rolling hash, window maintenance, boundary checks and chunk-buffer append execute for every input byte. BLAKE3 alone is a different and substantially smaller part of the pipeline. Benchmark chunking before considering a different cryptographic hash. Changing chunk boundaries changes snapshot/chunk identities and compatibility; an implementation optimization must keep boundaries identical.
4. **Filesystem metadata and directory sorting.** Hardlink discovery traverses and stats the tree before publication traverses it again. Every nonempty directory spills entries to JSON sort files and reads them back, even when fewer than 4096 entries fit in memory. A bounded in-memory fast path for these directories is a plausible optimization. Preserve the hardlink topology and source-change checks when reducing scans.
5. **Repeated metadata encoding.** Before the optimization below, `Store::put_object` called `encode`, then `Object::id` encoded the same object again. It now hashes the already encoded bytes, removing redundant validation/serialization while preserving object identity. This is a smaller opportunity than storage durability in the fresh-store measurements.

The benchmark and subsequent optimization preserve durability and hashing identities, and do not introduce a source-attribute cache. For normal use, build with `cargo build --release --locked` and run `target/release/mersync`; `target/debug/mersync` is not the performance baseline.

### Measured hashing run (2026-10-10)

[Raw JSONL measurements](measurements/hashing-2026-10-10.jsonl): Intel Core i7-9750H, Linux x86_64, temporary files on encrypted ext4 storage, optimized bench profile, default 32 MiB / 250-file fixtures, three repetitions. Source data was cached; no page-cache flush was performed. The 32 MiB random payload produced 426 chunks, averaging 78,766 bytes. Medians:

| Case | Time | Rate |
|---|---:|---:|
| Whole-file BLAKE3 in memory | 0.0095 s | 3,377 MiB/s |
| Chunking alone in memory | 0.0780 s | 410 MiB/s |
| Chunking plus chunk/file hashes in memory | 0.1131 s | 283 MiB/s |
| New durable chunks (1 MiB, 16 objects) | 0.2709 s | 3.69 MiB/s |
| Existing verified chunks (same objects) | 0.0053 s | 189 MiB/s |
| Publish 32 MiB, fresh store | 5.0588 s | 6.33 MiB/s |
| Publish 32 MiB, existing store | 0.2651 s | 121 MiB/s |
| Publish 250 small files, fresh store | 6.9558 s | 36 files/s |
| Publish 250 small files, existing store | 0.1525 s | 1,639 files/s |
| Publish eight independent copies, existing store | 0.1995 s | 160 MiB/s logical |
| Publish eight hardlinks, existing store | 0.1030 s | 311 MiB/s logical |

The large-file fresh-store run is about 45 times slower than chunking and hashing the same in-memory data. The isolated new-object write case is about 51 times slower than verifying its existing objects. Together with the serial durable-write code path, this points to object storage/durability as the first optimization target on this filesystem. These are complete-case comparisons, not a profiler's allocation of time to fsync alone. Hashing remains relevant for repeated publishing, and file-count overhead matters for small files. Storage, CPU scheduling, filesystem and dataset characteristics can change these rates substantially; three repetitions establish a local baseline, not a universal throughput guarantee.


### Batched publication optimization

Publisher writes now use a bounded batch of at most 256 pending objects. Each object is written to a private temporary file; deduplication checks staged or existing bytes. Up to eight workers fsync staged files, then immutable object names are installed without replacement. Changed prefix directories are fsynced with the same bounded concurrency; the objects directory is synced afterward to persist new prefixes. Only after these barriers succeed are temporary files removed and the retained/latest references written. `publish_ref` and `retain` flush pending objects before writing references. File fsyncs are retained; grouping them permits filesystem journal commits to overlap, while directory fsyncs are batched by prefix.

Source/hash errors discard uninstalled temporary objects. Completed intermediate batches can leave durable unreferenced objects, which normal GC can reclaim. A failed flush leaves latest unchanged. Standalone store writes retain immediate durability; the client SQLite backend is unchanged. Batches use eight fsync workers and at most 256 staged files, with IDs/paths in memory and payload bytes on disk. Whole-file/chunk hashing remains sequential. No published format or object identity changes.

Tests compare immediate and batched snapshot identities (including hardlinks, paged directories and timestamps), check that a failed flush cannot advance latest or overwrite a conflicting object, exercise retries and the staging limit, and verify cancellation cleanup. The existing end-to-end sync, recovery and integrity tests still apply. Actual power-loss injection at every durability boundary remains untested.

[Optimized raw measurements](measurements/hashing-2026-10-10-optimized.jsonl), using the same default fixtures, filesystem and three-repetition protocol:

| Publishing case | Before (median) | After (median) | Speedup |
|---|---:|---:|---:|
| 32 MiB, fresh store | 5.059 s / 6.33 MiB/s | 0.787 s / 40.67 MiB/s | 6.43× |
| 250 small files, fresh store | 6.956 s | 0.900 s | 7.73× |
| Eight independent copies, fresh store | 0.952 s | 0.285 s | 3.35× |
| Eight hardlinks, fresh store | 0.741 s | 0.176 s | 4.20× |
| 32 MiB, existing store | 0.265 s | 0.265 s | 1.00× |

The new isolated batch case syncs 16 new 64 KiB objects in a median 0.0333 s versus 0.1854 s for immediate writes measured in the same optimized run (5.56×). Existing-store results do not uniformly improve: the independent-copy case increased from 0.200 to 0.266 s in the recorded comparison, while small-file repeat publishing improved. CPU scheduling, filesystem latency and three-repetition noise affect those small durations; an initial optimized trial measured 0.193 s for the independent-copy repeat. The substantial and repeated gain is fresh-object publication. There is no claim of a universal repeat-publish speedup, nor a change to the per-file hashing/reuse policy. The optimized runner includes 15 cases with three samples each; the original baseline has 14, before the batched-write case was added.

### Second optimization round (2026-10-10)

The second round addresses the remaining items of the review above. Object identities, chunk boundaries and snapshot roots are unchanged; the benchmark rejects any root that differs between repetitions, layouts or verification modes.

1. **Chunker.** The rolling state after any byte depends only on the previous 64 bytes, because rotating a 64-bit value by 64 is the identity. Bytes before a chunk's minimum length cannot cut, so the chunker skips them and primes the hash from the 64 bytes that end at the minimum. Chunks are emitted as slices of the read buffer instead of being copied byte by byte. A unit test compares every boundary with the byte-at-a-time recurrence across nine parameter sets, stream lengths 0–3 MB and read sizes from 1 byte upward.
2. **Whole-file digest.** For files of 4 MiB or more, the digest runs on a second thread while the main thread chunks, hashes chunks and stores them.
3. **v1 batches.** Batches now hold up to 2048 objects, with 4–16 fsync workers (the CPU count, clamped). Objects are installed with `renameat2(RENAME_NOREPLACE)`, falling back to link and unlink. The staging directory is no longer fsynced after its temporary files are removed, because nothing references them. The durability order is unchanged: every staged file is fsynced, then the changed prefix directories, then `v1/objects`, and only then the refs.
4. **Directory sorting.** Directories with fewer than 4096 entries are sorted in memory, with no spill directory or JSON round trip.
5. **Hardlink discovery.** The separate pre-scan walk is gone. Publication runs a discovery pass that records groups. A second pass runs only if a group has several members inside the tree, and it revisits only directories that contain members. Link-free subdirectories reuse their discovery IDs after their directory metadata is checked again.
6. **Verification of existing objects.** `publish --verify-existing full` (the default) reads an existing object back and compares its bytes. A stored length mismatch is rejected without reading. `--verify-existing fast` reuses an object whose stored length matches, without reading it, so it cannot detect same-length corruption in the store.
7. **Store layout v2 (`publish --format v2`, the default for new stores).** Each publication appends its new objects to one pack, so a batch costs a fixed number of fsyncs instead of one per object: pack, index, directory, index list and refs. Clients fetch objects with HTTP Range requests. Chunks that are adjacent in a pack are fetched with one request. When a directory page is read, the client prefetches the uncached children together; objects in the response are verified when they are used. Existing v1 stores keep their layout; `--format v1` creates new v1 stores. See SPEC.md §7–8 for the layout and protocol.

### Publishing measurements

[Raw JSONL](measurements/hashing-2026-10-10-round2.jsonl): same machine and default fixtures as above, **five** repetitions. A desktop browser used several cores throughout this run, and single samples varied by up to 2×. Medians:

| Case | Baseline | Round 1 | Round 2, v1 | Round 2, v2 |
|---|---:|---:|---:|---:|
| Chunking alone in memory | 0.078 s | 0.096 s | 0.050 s | — |
| 32 MiB, fresh store | 5.059 s | 0.787 s | 0.511 s | 0.238 s |
| 32 MiB, existing store, full verify | 0.265 s | 0.265 s | 0.183 s | 0.153 s |
| 32 MiB, existing store, fast verify | — | — | 0.082 s | 0.086 s |
| 250 small files, fresh store | 6.956 s | 0.900 s | 0.628 s | 0.124 s |
| 250 small files, existing store, full verify | 0.153 s | 0.101 s | 0.101 s | 0.114 s |
| 250 small files, existing store, fast verify | — | — | 0.046 s | 0.082 s |
| Eight independent copies, fresh store | 0.952 s | 0.285 s | 0.157 s | 0.137 s |
| Eight hardlinks, fresh store | 0.741 s | 0.176 s | 0.133 s | 0.069 s |
| 16 new 64 KiB chunks, batched | — | 0.033 s | 0.027 s | 0.027 s |

Compared with the baseline, fresh-store publication of the 32 MiB file is 21× faster with v2 and 10× faster with v1. For 250 small files it is 56× faster with v2 and 11× faster with v1. In a separate check under the same load, full verification usually cost 15–40 ms more than fast verification for the 32 MiB file. That matches reading back about 32 MiB from the page cache with `cat` (about 35 ms). The larger gap in the table is mostly noise. Rerun on an idle machine before relying on differences below about 0.05 s.

### End-to-end smoke run, v1 and v2

[v1 JSONL](measurements/smoke-2026-10-10-v1.jsonl) and [v2 JSONL](measurements/smoke-2026-10-10-v2.jsonl), produced by `python3 scripts/benchmark.py --format v1|v2` against the bundled Python static host. The host now serves single byte ranges, as nginx does. Bytes are all HTTP bytes: metadata, chunks and prefetch.

| Scenario | v1 requests | v2 requests | v1 bytes | v2 bytes |
|---|---:|---:|---:|---:|
| Initial sync, 1000 identical small files | 1016 | 1010 | 67,766 | 68,611 |
| Change 100 small files | 307 | 11 | 21,400 | 36,230 |
| Initial sync, 16 MiB file | 215 | 12 | 16,785,712 | 16,801,181 |
| Insert 1 KiB into 16 MiB file | 9 | 10 | 43,834 | 44,490 |
| Incremental package for the 16 MiB change, fresh state | 217 | 20 | 16,786,867 | 16,818,661 |
| Initial sync, 1000 × 1 KiB partitions | 3014 | 240 | 1,216,714 | 1,411,346 |
| Change 1 of 1000 partitions | 10 | 11 | 8,048 | 8,882 |
| Skip 30 snapshots | 8 | 18 | 491 | 11,882 |
| Roll back | 101 | 101 | 2,100 | 3,075 |

v2 cuts requests wherever many objects are needed together. The extra bytes are mainly index entries (48 bytes per new object) and gaps of up to 16 KiB inside coalesced ranges. Indexes are merged in tiers of eight, so a client that skips many publications downloads only a few index files. The skip-30 case therefore needs 18 requests instead of 8, and the rest are index files. In two cases v2 does not reduce requests:
- **Identical files.** 1000 identical files still fetch their one shared chunk 1000 times, because the client keeps no content cache.
- **Rollback.** Rollback reconstructs 100 single-chunk files whose File objects are already cached, so nothing is prefetched.

Publishing the 1000 partitions took 0.33 s with v2 and 4.7 s with v1.
