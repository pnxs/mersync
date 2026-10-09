# Benchmarks and validation

Build `cargo build --release --locked`, then run:

```sh
python3 scripts/benchmark.py > benchmark-smoke.jsonl
python3 scripts/benchmark.py --full > benchmark-full.jsonl
python3 scripts/benchmark.py --full --clients 1000 > benchmark-load.jsonl
```

The smoke run uses 1000 small files and a 16 MiB file. Full mode uses 1,000,000 files in a directory hierarchy and a 1 GiB file. Both edit 100 small files, insert 1 KiB near the beginning of the large file, change one of 1000 format-agnostic partitions, skip 30 snapshots, roll back, and export an incremental package. Output includes per-run HTTP requests, metadata/content bytes, cache reuse events, bytes written and elapsed time. Publish operations have zero HTTP requests. Results depend on storage, filesystem and server; no throughput target is asserted.

The optional concurrent-reader case measures static ref retrieval only, using Python's test host. Use nginx and representative object requests for production load assessment; a 1000-client full synchronization load test is not yet included. Full benchmarks are intentionally opt-in because they create many files and substantial disk traffic. Peak client RSS is not measured by the runner yet; use `/usr/bin/time -v` around representative CLI runs.

Automated tests cover canonical encoding vectors/malformed inputs, deterministic chunking, insertion/deletion chunk reuse, random reconstruction, paged directories, A->C synchronization, rollback, executable bits/mtime, corruption, unexpected files, symlink rejection, interrupted HTTP responses, missing objects, ref changes during sync, change-only packages/deletion records, package retry/conflicts, process termination during materialization, recovery journals, locking and GC.

Remaining fault-validation work: power loss at every fsync/rename boundary, real disk-full and permission-failure injection, and a production-sized concurrent sync load test. These are not claimed as validated by the unit/integration suite.

## Measured smoke run (2026-10-08)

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
