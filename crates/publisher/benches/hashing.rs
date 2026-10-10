//! Release-only JSONL benchmarks. Fixture generation is outside measured regions.
use mersync_core::{Id, Params, Result, data_id, file_hasher, invalid};
use mersync_publisher::publish;
use mersync_store::{Format, Store, Verify};
use serde_json::json;
use std::{env, fs, hint::black_box, io::Read, path::Path, time::Instant};

fn setting(name: &str, default: usize) -> Result<usize> {
    let value = env::var(name).map_or(Ok(default), |s| s.parse().map_err(|_| invalid(name)))?;
    if value == 0 {
        return Err(invalid(format!("{name} must be positive")));
    }
    Ok(value)
}
fn timed<T>(
    case: &str,
    iteration: usize,
    bytes: u64,
    files: usize,
    f: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let start = Instant::now();
    let result = f()?;
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "{}",
        json!({"case":case,"iteration":iteration,"bytes":bytes,"files":files,
        "seconds":seconds,"mib_per_second":(bytes > 0).then_some(bytes as f64 / 1048576.0 / seconds),
        "files_per_second":(files > 0).then_some(files as f64 / seconds)})
    );
    Ok(result)
}
fn memory(data: &[u8], iterations: usize) -> Result<()> {
    for iteration in 0..iterations {
        timed("memory/file-hash", iteration, data.len() as u64, 1, || {
            let mut h = file_hasher();
            h.update(black_box(data));
            black_box(h.finalize());
            Ok(())
        })?;
        timed("memory/chunk-only", iteration, data.len() as u64, 1, || {
            let mut chunks = 0;
            mersync_chunker::split(&mut black_box(data), Params::default(), |b| {
                black_box(b);
                chunks += 1;
                Ok(())
            })?;
            black_box(chunks);
            Ok(())
        })?;
        timed(
            "memory/chunk-and-hashes",
            iteration,
            data.len() as u64,
            1,
            || {
                let mut h = file_hasher();
                mersync_chunker::split(&mut black_box(data), Params::default(), |b| {
                    h.update(b);
                    black_box(data_id(b));
                    Ok(())
                })?;
                black_box(h.finalize());
                Ok(())
            },
        )?;
    }
    Ok(())
}
fn workload(
    name: &str,
    source: &Path,
    bytes: u64,
    files: usize,
    iterations: usize,
    workspace: &Path,
) -> Result<()> {
    let mut expected: Option<Id> = None;
    // v1 keeps the historical case names; v2 cases are prefixed `publish-v2`.
    for (format, prefix) in [(Format::V1, "publish"), (Format::V2, "publish-v2")] {
        for iteration in 0..iterations {
            // A fresh store means missing objects, not a cold operating-system page cache.
            let repo = workspace.join(format!("{name}-{prefix}-{iteration}"));
            let store = Store::create(&repo, format)?;
            let root = timed(
                &format!("{prefix}/{name}/fresh-store"),
                iteration,
                bytes,
                files,
                || publish(source, &store, Params::default(), false),
            )?;
            if expected.is_some_and(|old| old != root) {
                return Err(invalid("non-deterministic publication"));
            }
            expected = Some(root);
            for (verify, suffix) in [(Verify::Full, ""), (Verify::Fast, "-fast")] {
                let store = store.clone().with_verify(verify);
                let repeated = timed(
                    &format!("{prefix}/{name}/existing-store{suffix}"),
                    iteration,
                    bytes,
                    files,
                    || publish(source, &store, Params::default(), false),
                )?;
                if root != repeated {
                    return Err(invalid("repeated publication changed root"));
                }
            }
            fs::remove_dir_all(repo)?;
        }
    }
    Ok(())
}
fn object_writes(data: &[u8], iterations: usize, workspace: &Path) -> Result<()> {
    let samples = &data[..1024 * 1024];
    for iteration in 0..iterations {
        let path = workspace.join(format!("objects-{iteration}"));
        let store = Store::new(&path)?;
        for label in ["store/new-durable-chunks", "store/existing-verified-chunks"] {
            timed(label, iteration, samples.len() as u64, 16, || {
                for chunk in samples.chunks(65536) {
                    black_box(store.put_data(chunk)?);
                }
                Ok(())
            })?;
        }
        fs::remove_dir_all(path)?;
        let batched_path = workspace.join(format!("batched-objects-{iteration}"));
        let batched = Store::new(&batched_path)?;
        let _guard = batched.writer_lock()?;
        timed(
            "store/batched-new-durable-chunks",
            iteration,
            samples.len() as u64,
            16,
            || {
                let batch = batched.publication_batch()?;
                for chunk in samples.chunks(65536) {
                    black_box(batch.put_data(chunk)?);
                }
                batch.flush_publication()
            },
        )?;
        fs::remove_dir_all(batched_path)?;
        let packed_path = workspace.join(format!("packed-objects-{iteration}"));
        let packed = Store::create(&packed_path, Format::V2)?;
        let _guard = packed.writer_lock()?;
        timed(
            "store/v2-pack-new-durable-chunks",
            iteration,
            samples.len() as u64,
            16,
            || {
                let batch = packed.publication_batch()?;
                for chunk in samples.chunks(65536) {
                    black_box(batch.put_data(chunk)?);
                }
                batch.flush_publication()
            },
        )?;
        fs::remove_dir_all(packed_path)?;
    }
    Ok(())
}
fn run() -> Result<()> {
    if cfg!(debug_assertions) {
        eprintln!("Hashing benchmark requires cargo bench (release optimizations).");
        return Ok(());
    }
    let mib = setting("MERSYNC_BENCH_MIB", 32)?;
    let iterations = setting("MERSYNC_BENCH_ITERATIONS", 3)?;
    let files = setting("MERSYNC_BENCH_FILES", 250)?;
    let len = mib
        .checked_mul(1048576)
        .ok_or_else(|| invalid("benchmark size overflow"))?;
    println!(
        "{}",
        json!({"configuration":{"mib":mib,"iterations":iterations,"small_files":files,
        "params":Params::default(),"profile":"release","os":env::consts::OS,"arch":env::consts::ARCH}})
    );
    let mut state = 0x123456789abcdefu64;
    let data: Vec<u8> = (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let mut chunks = 0usize;
    let mut min = usize::MAX;
    let mut max = 0;
    mersync_chunker::split(&mut &data[..], Params::default(), |b| {
        chunks += 1;
        min = min.min(b.len());
        max = max.max(b.len());
        Ok(())
    })?;
    println!(
        "{}",
        json!({"chunk_distribution":{"chunks":chunks,"min_bytes":min,
        "max_bytes":max,"mean_bytes":len as f64 / chunks as f64}})
    );
    memory(&data, iterations)?;
    let temp = tempfile::Builder::new()
        .prefix("mersync-hashing-")
        .tempdir()?;
    let large = temp.path().join("large");
    fs::create_dir(&large)?;
    fs::write(large.join("payload"), &data)?;
    for iteration in 0..iterations {
        timed("io/read-only", iteration, len as u64, 1, || {
            let mut file = fs::File::open(large.join("payload"))?;
            let mut buf = [0; 65536];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                black_box(&buf[..n]);
            }
            Ok(())
        })?;
    }
    object_writes(&data, iterations, temp.path())?;
    workload("large", &large, len as u64, 1, iterations, temp.path())?;
    let small = temp.path().join("small");
    fs::create_dir(&small)?;
    for i in 0..files {
        let mut bytes = data[..1024].to_vec();
        bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
        fs::write(small.join(format!("{i:08}")), bytes)?;
    }
    workload(
        "small",
        &small,
        files as u64 * 1024,
        files,
        iterations,
        temp.path(),
    )?;
    let aliases = 8;
    let part = len / aliases;
    let copies = temp.path().join("copies");
    let links = temp.path().join("hardlinks");
    fs::create_dir(&copies)?;
    fs::create_dir(&links)?;
    fs::write(links.join("00"), &data[..part])?;
    for i in 0..aliases {
        fs::write(copies.join(format!("{i:02}")), &data[..part])?;
        if i > 0 {
            fs::hard_link(links.join("00"), links.join(format!("{i:02}")))?;
        }
    }
    workload(
        "copies",
        &copies,
        (part * aliases) as u64,
        aliases,
        iterations,
        temp.path(),
    )?;
    workload(
        "hardlinks",
        &links,
        (part * aliases) as u64,
        aliases,
        iterations,
        temp.path(),
    )?;
    if let Some(source) = env::var_os("MERSYNC_BENCH_SOURCE") {
        // Real sources are read only; generated stores are always outside the source.
        // Byte/file counts are unspecified here to avoid a separate potentially costly traversal.
        workload("custom", Path::new(&source), 0, 0, iterations, temp.path())?;
    }
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("benchmark failed: {e}");
        std::process::exit(1);
    }
}
