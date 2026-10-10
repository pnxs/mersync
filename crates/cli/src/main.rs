use clap::{Parser, Subcommand, ValueEnum};
use mersync_core::{Id, Params, Result, invalid};
use mersync_store::{Format, Store, Verify, atomic_write, bounded_read, ensure_dir, lock};
use mersync_transport::{Source, UrlSource};
use std::{
    io::{self, Write},
    path::PathBuf,
    time::Instant,
};

#[derive(Parser)]
#[command(
    name = "mersync",
    version,
    about = "Content-addressed snapshots and incremental file packages over static HTTP"
)]
struct Cli {
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}
#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Snapshot,
    Incremental,
}
#[derive(Clone, Copy, ValueEnum)]
enum StoreFormat {
    /// One static file per object (v1/objects).
    V1,
    /// Objects in immutable packs fetched with HTTP Range requests (v2/packs).
    V2,
}
#[derive(Clone, Copy, ValueEnum)]
enum VerifyExisting {
    /// Read existing objects back and compare their bytes before reuse.
    Full,
    /// Reuse existing objects whose stored length matches, without reading them.
    Fast,
}
#[derive(Subcommand)]
enum Command {
    /// Initialize a local sync directory with .mersync metadata.
    Init {
        #[arg(default_value = ".")]
        directory: PathBuf,
    },
    /// Publish a quiesced source directory into a static HTTP store.
    Publish {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        store: PathBuf,
        #[arg(long, default_value_t = 16384)]
        min_chunk: u64,
        #[arg(long, default_value_t = 262144)]
        max_chunk: u64,
        #[arg(long, default_value_t = 16)]
        mask_bits: u64,
        #[arg(long)]
        timestamps: bool,
        /// Layout of a new store; an existing store keeps its layout [default: v2].
        #[arg(long, value_enum)]
        format: Option<StoreFormat>,
        /// How objects already in the store are checked before reuse.
        #[arg(long, value_enum, default_value = "full")]
        verify_existing: VerifyExisting,
    },
    /// Activate a snapshot or export an incremental change package.
    Sync {
        #[arg(long)]
        url: String,
        #[arg(long, default_value = "latest")]
        target: String,
        /// Override the default .mersync directory.
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "snapshot")]
        mode: Mode,
        #[arg(long)]
        from: Option<Id>,
        #[arg(long)]
        changes: Option<PathBuf>,
        #[arg(long)]
        allow_http: bool,
    },
    /// Compare two retained snapshots without reading file content.
    Diff {
        #[arg(long)]
        store: PathBuf,
        from: Id,
        to: Id,
    },
    /// Show the authoritative active snapshot and pending journal.
    Status {
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long, conflicts_with = "state")]
        output: Option<PathBuf>,
    },
    /// Verify active files, selected metadata and cached manifests.
    Verify {
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long, conflicts_with = "state")]
        output: Option<PathBuf>,
    },
    /// Collect unreferenced objects (dry-run unless --apply is given).
    Gc {
        #[arg(long)]
        store: PathBuf,
        #[arg(long, conflicts_with = "apply")]
        dry_run: bool,
        #[arg(long)]
        apply: bool,
    },
    /// Verify and display a metadata object as JSON.
    Inspect {
        #[arg(long)]
        store: PathBuf,
        hash: Id,
    },
}
fn print(value: serde_json::Value, json: bool) -> Result<()> {
    let mut out = io::stdout().lock();
    if json {
        serde_json::to_writer(&mut out, &value)
    } else {
        serde_json::to_writer_pretty(&mut out, &value)
    }
    .map_err(|e| invalid(e.to_string()))?;
    writeln!(out)?;
    Ok(())
}
fn configured_output(state: &std::path::Path) -> Result<PathBuf> {
    serde_json::from_slice(&bounded_read(&state.join("output.json"), 65536)?)
        .map_err(|e| invalid(e.to_string()))
}
fn find_state(state: Option<PathBuf>, output: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(state) = state {
        return Ok(state);
    }
    if let Some(output) = output {
        return Ok(output.join(".mersync"));
    }
    let cwd = std::env::current_dir()?;
    for parent in cwd.ancestors() {
        let state = parent.join(".mersync");
        if state.is_dir() {
            return Ok(state);
        }
    }
    Err(invalid(
        "no .mersync directory found; run mersync init or specify --output/--state",
    ))
}
fn run(cli: Cli) -> Result<()> {
    let started = Instant::now();
    let json = cli.json;
    match cli.command {
        Command::Init { directory } => {
            ensure_dir(&directory)?;
            let output = directory.canonicalize()?;
            let state = output.join(".mersync");
            let _guard = lock(&state)?;
            let config = state.join("output.json");
            if config.exists() {
                if configured_output(&state)? != output {
                    return Err(invalid("state belongs to another output"));
                }
            } else {
                atomic_write(
                    &config,
                    &serde_json::to_vec(&output).map_err(|e| invalid(e.to_string()))?,
                )?;
            }
            Store::metadata(&state)?;
            print(serde_json::json!({"output": output, "state": state}), json)
        }
        Command::Publish {
            source,
            store,
            min_chunk,
            max_chunk,
            mask_bits,
            timestamps,
            format,
            verify_existing,
        } => {
            let existing = store.join("v1").exists() || store.join("v2").exists();
            let store = match (existing, format) {
                (true, None) => Store::new(store)?,
                (_, format) => Store::create(
                    store,
                    match format {
                        Some(StoreFormat::V1) => Format::V1,
                        Some(StoreFormat::V2) | None => Format::V2,
                    },
                )?,
            }
            .with_verify(match verify_existing {
                VerifyExisting::Full => Verify::Full,
                VerifyExisting::Fast => Verify::Fast,
            });
            let id = mersync_publisher::publish(
                &source,
                &store,
                Params {
                    version: 1,
                    min: min_chunk,
                    max: max_chunk,
                    mask_bits,
                },
                timestamps,
            )?;
            print(
                serde_json::json!({"root":id,"seconds":started.elapsed().as_secs_f64()}),
                json,
            )
        }
        Command::Sync {
            url,
            target,
            state,
            output,
            mode,
            from,
            changes,
            allow_http,
        } => {
            match mode {
                Mode::Snapshot if from.is_some() || changes.is_some() => {
                    return Err(invalid("--from/--changes require incremental mode"));
                }
                Mode::Incremental if from.is_none() || changes.is_none() => {
                    return Err(invalid("incremental mode requires --from and --changes"));
                }
                _ => {}
            }
            let (state, output) = match mode {
                Mode::Snapshot => match output {
                    Some(output) => (state.unwrap_or_else(|| output.join(".mersync")), output),
                    None => {
                        let state = find_state(state, None)?;
                        let output = configured_output(&state)?;
                        (state, output)
                    }
                },
                Mode::Incremental => {
                    let output =
                        output.ok_or_else(|| invalid("incremental mode requires --output"))?;
                    (find_state(state, None)?, output)
                }
            };
            let cache = Store::metadata(&state)?;
            let _guard = cache.writer_lock()?;
            let mut source = UrlSource::new(&url, cache, allow_http)?;
            let target = if target == "latest" {
                source.latest()?
            } else {
                target.parse()?
            };
            let result = match mode {
                Mode::Snapshot => serde_json::to_value(mersync_sync::sync_snapshot(
                    &mut source,
                    target,
                    &state,
                    &output,
                )?),
                Mode::Incremental => serde_json::to_value(mersync_sync::export_incremental(
                    &mut source,
                    from.unwrap(),
                    target,
                    &state,
                    &output,
                    &changes.unwrap(),
                )?),
            }
            .map_err(|e| invalid(e.to_string()))?;
            mersync_sync::gc::collect_metadata_locked(&source.cache)?;
            print(
                serde_json::json!({"result":result,"http":source.metrics,"seconds":started.elapsed().as_secs_f64()}),
                json,
            )
        }
        Command::Diff { store, from, to } => {
            let mut store = Store::new(store)?;
            let _guard = store.writer_lock()?;
            let version = mersync_sync::tree::report_version(&mut store, from, to)?;
            mersync_sync::tree::validate_hardlink_groups(&mut store, to)?;
            let mut out = io::stdout().lock();
            write!(
                out,
                "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
            )?;
            let mut first = true;
            mersync_sync::tree::diff(&mut store, from, to, |c| {
                if !first {
                    write!(out, ",")?;
                }
                first = false;
                serde_json::to_writer(&mut out, &c).map_err(|e| invalid(e.to_string()))
            })?;
            writeln!(out, "]}}")?;
            Ok(())
        }
        Command::Status { state, output } => {
            let state = find_state(state, output)?;
            let output = configured_output(&state)?;
            let _guard = lock(&state)?;
            print(
                serde_json::json!({"active":mersync_sync::active_root(&output)?,"output":output,"pending":state.join("journal.json").exists()}),
                json,
            )
        }
        Command::Verify { state, output } => {
            let state = find_state(state, output)?;
            let output = configured_output(&state)?;
            let _state_guard = lock(&state)?;
            let meta = output.join(".mersync");
            let _output_guard = if state.canonicalize()? != meta.canonicalize()? {
                Some(lock(&meta)?)
            } else {
                None
            };
            if state.join("journal.json").exists() {
                return Err(invalid("unfinished sync; resume sync before verifying"));
            }
            let mut store = Store::metadata(&state)?;
            let _cache_guard = store.writer_lock()?;
            let root =
                mersync_sync::active_root(&output)?.ok_or_else(|| invalid("no active snapshot"))?;
            mersync_sync::verify_tree(
                &mut store,
                root,
                &if meta.join("root").exists() {
                    output.clone()
                } else {
                    output.join("generations").join(root.to_string())
                },
            )?;
            print(serde_json::json!({"root":root,"clean":true}), json)
        }
        Command::Gc {
            store,
            dry_run: _,
            apply,
        } => {
            let store = Store::new(store)?;
            print(
                serde_json::to_value(mersync_sync::gc::collect(&store, !apply)?)
                    .map_err(|e| invalid(e.to_string()))?,
                json,
            )
        }
        Command::Inspect { store, hash } => {
            let store = Store::new(store)?;
            let _guard = store.writer_lock()?;
            print(
                serde_json::to_value(store.object(hash)?).map_err(|e| invalid(e.to_string()))?,
                json,
            )
        }
    }
}
fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(io::stderr)
        .try_init();
    let cli = Cli::parse();
    let json = cli.json;
    if let Err(e) = run(cli) {
        if json {
            eprintln!("{}", serde_json::json!({"error":e.to_string()}));
        } else {
            eprintln!("mersync: {e}");
        }
        std::process::exit(1);
    }
}
