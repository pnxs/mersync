use clap::{Parser, Subcommand, ValueEnum};
use mersync_core::{Id, Kind, Object, OrInvalid, Params, Result, invalid};
use mersync_store::{Store, Verify, ensure_dir, lock};
use mersync_sync::{Config, tree::Operation};
use mersync_transport::{Metrics, Source, UrlSource, check_url};
use serde_json::json;
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    time::Instant,
};

#[derive(Parser)]
#[command(
    name = "mersync",
    version,
    about = "Content-addressed snapshots and incremental file packages over static HTTP"
)]
struct Cli {
    /// Print machine-readable JSON instead of text.
    #[arg(long, global = true)]
    json: bool,
    /// Run as if started in this directory.
    #[arg(short = 'C', global = true, value_name = "DIR")]
    dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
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
    /// Create a directory that follows a store, and sync it for the first time.
    Clone {
        /// Store URL (https://, or file:// for a local store).
        url: String,
        /// Directory to create or fill [default: current directory].
        directory: Option<PathBuf>,
        /// Snapshot hash to install instead of the latest one.
        #[arg(long, default_value = "latest")]
        target: String,
        /// Permit a plain http:// URL.
        #[arg(long)]
        allow_http: bool,
    },
    /// Prepare a directory without syncing, or change the store it follows.
    Init {
        #[arg(default_value = ".")]
        directory: PathBuf,
        /// Store URL that `mersync sync` uses.
        #[arg(long)]
        url: Option<String>,
        /// Permit a plain http:// URL.
        #[arg(long)]
        allow_http: bool,
    },
    /// Bring the current mersync directory up to date with its store.
    Sync {
        /// Snapshot hash to install instead of the latest one (also rolls back).
        #[arg(long, default_value = "latest")]
        target: String,
    },
    /// Write a package with the files that changed between two snapshots.
    Export {
        /// Baseline snapshot hash the consumer already has.
        #[arg(long)]
        from: Id,
        /// Snapshot hash to export.
        #[arg(long, default_value = "latest")]
        target: String,
        /// New package directory (receives files/ and changes.json).
        package: PathBuf,
    },
    /// Show the installed snapshot and any unfinished sync.
    Status,
    /// Check installed files and metadata against the installed snapshot.
    Verify,
    /// Publish a quiesced source directory into a store.
    Publish {
        source: PathBuf,
        store: PathBuf,
        #[arg(long, default_value_t = 16384)]
        min_chunk: u64,
        #[arg(long, default_value_t = 262144)]
        max_chunk: u64,
        #[arg(long, default_value_t = 16)]
        mask_bits: u64,
        /// Preserve modification times.
        #[arg(long)]
        timestamps: bool,
        /// How objects already in the store are checked before reuse.
        #[arg(long, value_enum, default_value = "full")]
        verify_existing: VerifyExisting,
    },
    /// List the changes between two snapshots of a store without reading content.
    Diff { store: PathBuf, from: Id, to: Id },
    /// Remove unreferenced objects from a store (shows what would go unless --apply).
    Gc {
        store: PathBuf,
        #[arg(long)]
        apply: bool,
    },
    /// Show a metadata object of a store.
    Inspect { store: PathBuf, hash: Id },
}

/// A mersync directory: the synced tree, its `.mersync` state and configuration.
struct Workdir {
    output: PathBuf,
    state: PathBuf,
    config: Config,
}
impl Workdir {
    /// The nearest directory at or above `start` that contains `.mersync/config.json`.
    fn find(start: &Path) -> Result<Self> {
        let start = start.canonicalize()?;
        for dir in start.ancestors() {
            let state = dir.join(".mersync");
            if let Some(config) = Config::load(&state)? {
                let output = config.output_dir(&state)?;
                if output != dir {
                    return Err(invalid(format!(
                        "{} belongs to {}",
                        state.display(),
                        output.display()
                    )));
                }
                return Ok(Self {
                    output: dir.to_owned(),
                    state,
                    config,
                });
            }
        }
        Err(invalid(format!(
            "{} is not inside a mersync directory; use `mersync clone URL DIR`",
            start.display()
        )))
    }
    /// Create (or reuse) `.mersync` in `dir`, updating the store if one is given.
    fn init(dir: &Path, url: Option<String>, allow_http: bool) -> Result<Self> {
        ensure_dir(dir)?;
        let output = dir.canonicalize()?;
        let state = output.join(".mersync");
        let _guard = lock(&state)?;
        let mut config = Config::bind(&state, &output)?;
        if let Some(url) = url {
            check_url(&url, allow_http)?;
            config.url = Some(url);
            config.allow_http = allow_http;
            config.save(&state)?;
        }
        Store::metadata(&state)?;
        Ok(Self {
            output,
            state,
            config,
        })
    }
    fn source(&self) -> Result<UrlSource> {
        let url = self.config.url.as_deref().ok_or_else(|| {
            invalid("no store configured; run `mersync init --url URL` in this directory")
        })?;
        UrlSource::new(url, Store::metadata(&self.state)?, self.config.allow_http)
    }
}
fn resolve(source: &mut UrlSource, target: &str) -> Result<Id> {
    if target == "latest" {
        source.latest()
    } else {
        target.parse()
    }
}

fn bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
fn seconds(started: Instant) -> String {
    format!("{:.2} s", started.elapsed().as_secs_f64())
}
fn plural(n: u64, word: &str) -> String {
    format!("{n} {word}{}", if n == 1 { "" } else { "s" })
}
/// One line describing network use; local file:// stores make no requests.
fn transfer(m: &Metrics) -> String {
    let total = m.metadata_bytes + m.chunk_bytes + m.prefetch_bytes;
    if m.requests == 0 {
        format!("{} read from the store", bytes(total))
    } else {
        format!(
            "{} downloaded in {}",
            bytes(total),
            plural(m.requests, "request")
        )
    }
}

struct Output {
    json: bool,
}
impl Output {
    /// Print `value` as JSON, or the text produced by `text`.
    fn emit(&self, value: serde_json::Value, text: impl FnOnce() -> String) -> Result<()> {
        let mut out = io::stdout().lock();
        if self.json {
            serde_json::to_writer(&mut out, &value).or_invalid()?;
            writeln!(out)?;
        } else {
            write!(out, "{}", text())?;
        }
        Ok(())
    }
}

fn sync(out: &Output, dir: &Workdir, target: &str, started: Instant) -> Result<()> {
    let mut source = dir.source()?;
    let _guard = source.cache.writer_lock()?;
    let target = resolve(&mut source, target)?;
    let result = mersync_sync::sync_snapshot(&mut source, target, &dir.state, &dir.output)?;
    mersync_sync::gc::collect_metadata_locked(&source.cache)?;
    let m = &source.metrics;
    out.emit(
        json!({"result": result, "http": m, "seconds": started.elapsed().as_secs_f64()}),
        || {
            let path = dir.output.display();
            if result.unchanged {
                return format!("{path} is up to date at {target}\n");
            }
            let mut s = match result.previous {
                None => format!("Installed {target} into {path}\n"),
                Some(previous) => format!("Updated {path} to {target}\n  from      {previous}\n"),
            };
            s += &format!(
                "  changes   {}, {} written\n  transfer  {}\n  time      {}\n",
                plural(result.changed_files, "file"),
                bytes(result.bytes_written),
                transfer(m),
                seconds(started),
            );
            s
        },
    )
}

fn print_diff(out: &Output, store: &mut Store, from: Id, to: Id) -> Result<()> {
    mersync_sync::tree::validate_hardlink_groups(store, to)?;
    let mut w = io::stdout().lock();
    if out.json {
        let version = mersync_sync::tree::REPORT_VERSION;
        write!(
            w,
            "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\",\"changes\":["
        )?;
    }
    let mut count = 0u64;
    mersync_sync::tree::diff(store, from, to, |c| {
        if out.json {
            if count > 0 {
                write!(w, ",")?;
            }
            serde_json::to_writer(&mut w, &c).or_invalid()?;
        } else {
            let mark = match c.operation {
                Operation::Add => '+',
                Operation::Update => '~',
                Operation::Delete => '-',
            };
            let slash = if c.kind == Kind::Directory { "/" } else { "" };
            let path = if c.path.is_empty() { "." } else { &c.path };
            writeln!(w, "{mark} {path}{slash}")?;
        }
        count += 1;
        Ok(())
    })?;
    if out.json {
        writeln!(w, "]}}")?;
    } else {
        writeln!(w, "{}", plural(count, "change"))?;
    }
    Ok(())
}

/// Text rendering of a metadata object for `inspect`.
fn describe(object: &Object) -> String {
    let mut s = String::new();
    match object {
        Object::Snapshot {
            root,
            params,
            hardlinks,
        } => {
            s += &format!("Snapshot\n  root       {root}\n");
            s += &format!(
                "  chunking   min {} / max {} / mask {} bits\n",
                bytes(params.min),
                bytes(params.max),
                params.mask_bits
            );
            s += &format!("  hardlinks  {}\n", if *hardlinks { "yes" } else { "no" });
        }
        Object::Directory {
            metadata,
            entries,
            pages,
        } => {
            s += "Directory\n";
            if let Some((secs, nanos)) = metadata.mtime {
                s += &format!("  mtime  {secs}.{nanos:09}\n");
            }
            for e in entries {
                let kind = if e.kind == Kind::Directory {
                    "dir "
                } else {
                    "file"
                };
                s += &format!("  {kind}  {}  {}", e.id, e.name);
                if let Some(anchor) = &e.hardlink {
                    s += &format!("  (linked to {anchor})");
                }
                s += "\n";
            }
            for p in pages {
                s += &format!("  page  {p}\n");
            }
        }
        Object::File {
            size,
            digest,
            tree,
            metadata,
            ..
        } => {
            s += &format!(
                "File\n  size        {}\n  digest      {digest}\n",
                bytes(*size)
            );
            s += &format!(
                "  chunks      {}\n  executable  {}\n",
                tree.map_or("none (empty file)".into(), |t| t.to_string()),
                if metadata.executable != 0 {
                    "yes"
                } else {
                    "no"
                }
            );
        }
        Object::ChunkListNode { leaves, branches } => {
            s += "Chunk list\n";
            for c in leaves {
                s += &format!("  chunk  {}  {}\n", c.id, bytes(c.length));
            }
            for b in branches {
                s += &format!(
                    "  node   {}  {} in {}\n",
                    b.id,
                    bytes(b.bytes),
                    plural(b.chunks, "chunk")
                );
            }
        }
    }
    s
}

fn run(cli: Cli) -> Result<()> {
    let started = Instant::now();
    let out = Output { json: cli.json };
    let cwd = match cli.dir {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };
    let here = |path: PathBuf| {
        if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        }
    };
    match cli.command {
        Command::Clone {
            url,
            directory,
            target,
            allow_http,
        } => {
            let path = here(directory.unwrap_or_default());
            if let Some(Config { url: Some(old), .. }) = Config::load(&path.join(".mersync"))? {
                return Err(invalid(format!(
                    "{} already follows {old}; run `mersync sync` there",
                    path.display()
                )));
            }
            // Reject a malformed URL before creating anything.
            check_url(&url, allow_http)?;
            let dir = Workdir::init(&path, Some(url), allow_http)?;
            sync(&out, &dir, &target, started)
        }
        Command::Init {
            directory,
            url,
            allow_http,
        } => {
            let dir = Workdir::init(&here(directory), url, allow_http)?;
            out.emit(
                json!({"output": dir.output, "url": dir.config.url}),
                || match &dir.config.url {
                    Some(url) => format!(
                        "Initialized {} to follow {url}\nRun `mersync sync` there to install the latest snapshot.\n",
                        dir.output.display()
                    ),
                    None => format!(
                        "Initialized {}\nSet its store with `mersync init --url URL`.\n",
                        dir.output.display()
                    ),
                },
            )
        }
        Command::Sync { target } => sync(&out, &Workdir::find(&cwd)?, &target, started),
        Command::Export {
            from,
            target,
            package,
        } => {
            let dir = Workdir::find(&cwd)?;
            let package = here(package);
            let changes = package.join("changes.json");
            let mut source = dir.source()?;
            let _guard = source.cache.writer_lock()?;
            let target = resolve(&mut source, &target)?;
            let result = mersync_sync::export_incremental(
                &mut source,
                from,
                target,
                &dir.state,
                &package,
                &changes,
            )?;
            mersync_sync::gc::collect_metadata_locked(&source.cache)?;
            let m = &source.metrics;
            out.emit(
                json!({"result": result, "http": m, "seconds": started.elapsed().as_secs_f64()}),
                || {
                    format!(
                        "Exported {} ({} of files) to {}\n  from      {from}\n  to        {target}\n  report    {}\n  transfer  {}\n  time      {}\n",
                        plural(result.changes, "change"),
                        bytes(result.bytes_written),
                        package.display(),
                        changes.display(),
                        transfer(m),
                        seconds(started),
                    )
                },
            )
        }
        Command::Status => {
            let dir = Workdir::find(&cwd)?;
            let _guard = lock(&dir.state)?;
            let active = mersync_sync::active_root(&dir.output)?;
            let pending = dir.state.join("journal.json").exists();
            out.emit(
                json!({"output": dir.output, "url": dir.config.url, "active": active, "pending": pending}),
                || {
                    let mut s = format!("Directory  {}\n", dir.output.display());
                    s += &format!(
                        "Store      {}\n",
                        dir.config
                            .url
                            .as_deref()
                            .unwrap_or("(none; set with `mersync init --url URL`)")
                    );
                    s += &format!(
                        "Snapshot   {}\n",
                        active.map_or("(none installed yet)".into(), |id| id.to_string())
                    );
                    if pending {
                        s += "An interrupted sync is pending; run `mersync sync` to finish it.\n";
                    }
                    s
                },
            )
        }
        Command::Verify => {
            let dir = Workdir::find(&cwd)?;
            let _guard = lock(&dir.state)?;
            if dir.state.join("journal.json").exists() {
                return Err(invalid(
                    "unfinished sync; run `mersync sync` before verifying",
                ));
            }
            let mut store = Store::metadata(&dir.state)?;
            let _cache_guard = store.writer_lock()?;
            let root = mersync_sync::active_root(&dir.output)?
                .ok_or_else(|| invalid("no snapshot installed yet"))?;
            mersync_sync::verify_tree(&mut store, root, &dir.output)?;
            out.emit(json!({"root": root, "clean": true}), || {
                format!("{} matches snapshot {root}\n", dir.output.display())
            })
        }
        Command::Publish {
            source,
            store,
            min_chunk,
            max_chunk,
            mask_bits,
            timestamps,
            verify_existing,
        } => {
            let (source, store_path) = (here(source), here(store));
            let store = Store::new(&store_path)?.with_verify(match verify_existing {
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
            out.emit(
                json!({"root": id, "seconds": started.elapsed().as_secs_f64()}),
                || {
                    format!(
                        "Published snapshot {id}\n  from  {}\n  into  {}\n  time  {}\n",
                        source.display(),
                        store_path.display(),
                        seconds(started)
                    )
                },
            )
        }
        Command::Diff { store, from, to } => {
            let mut store = Store::new(here(store))?;
            let _guard = store.writer_lock()?;
            print_diff(&out, &mut store, from, to)
        }
        Command::Gc { store, apply } => {
            let store = Store::new(here(store))?;
            let result = mersync_sync::gc::collect(&store, !apply)?;
            out.emit(serde_json::to_value(&result).or_invalid()?, || {
                let what = format!(
                    "{} ({})",
                    plural(result.objects, "object"),
                    bytes(result.bytes)
                );
                if result.objects == 0 {
                    "Nothing to remove.\n".into()
                } else if result.dry_run {
                    format!("Would remove {what}; run again with --apply to delete them.\n")
                } else {
                    format!("Removed {what}.\n")
                }
            })
        }
        Command::Inspect { store, hash } => {
            let store = Store::new(here(store))?;
            let _guard = store.writer_lock()?;
            let object = store.object(hash)?;
            out.emit(serde_json::to_value(&object).or_invalid()?, || {
                describe(&object)
            })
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
            eprintln!("{}", json!({"error": e.to_string()}));
        } else {
            eprintln!("mersync: {e}");
        }
        std::process::exit(1);
    }
}
