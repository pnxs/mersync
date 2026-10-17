mod auth;
mod diff;
mod fmt;
mod progress;
mod store;
mod tree;

use clap::{Parser, Subcommand};
use fmt::{bytes, elapsed, plural, rate, transfer};
use mersync_core::{Id, Kind, Object, OrInvalid, Result, invalid};
use mersync_store::{Store, ensure_dir, lock};
use mersync_sync::{Config, STATE_DIR, pending_sync, resolve_target};
use mersync_transport::{AuthConfig, ProgressEvent, Source, UrlSource, check_url_with_auth};
use serde_json::json;
use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    time::Instant,
};
use tracing_subscriber::{EnvFilter, filter::LevelFilter, fmt::time::uptime};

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
    /// Print nothing except errors.
    #[arg(short, long, global = true, conflicts_with = "json")]
    quiet: bool,
    /// Hide periodic sync statistics, keeping the final summary.
    #[arg(long, global = true)]
    no_progress: bool,
    /// Print diagnostic traces to stderr: error, warn, info, debug (default) or
    /// trace. `debug` shows every HTTP request or store read; `trace` also shows
    /// each object lookup and file decision.
    #[arg(
        long,
        global = true,
        value_name = "LEVEL",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "debug"
    )]
    debug: Option<LevelFilter>,
    /// Run as if started in this directory.
    #[arg(short = 'C', global = true, value_name = "DIR")]
    dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Inspect and manage a local published store.
    Store {
        #[command(subcommand)]
        command: store::Command,
    },
    /// Create a directory that follows a store, and sync it for the first time.
    Clone {
        /// Store URL (https://, or file:// for a local store).
        url: String,
        /// Directory to create or fill [default: current directory].
        directory: Option<PathBuf>,
        /// Snapshot hash or named ref to install instead of the latest one.
        #[arg(long, default_value = "latest")]
        target: String,
        #[command(flatten)]
        remote: auth::RemoteOptions,
    },
    /// Prepare a directory without syncing, or change the store it follows.
    Init {
        #[arg(default_value = ".")]
        directory: PathBuf,
        /// Store URL that `mersync sync` uses.
        #[arg(long)]
        url: Option<String>,
        #[command(flatten)]
        remote: auth::RemoteOptions,
    },
    /// Bring the current mersync directory up to date with its store.
    Sync {
        /// Snapshot hash or named ref to install instead of the latest one (also rolls back).
        #[arg(long, default_value = "latest")]
        target: String,
    },
    /// Write a package with the files that changed between two snapshots.
    Export {
        /// Baseline snapshot hash the consumer already has.
        #[arg(long)]
        from: Id,
        /// Snapshot hash or named ref to export.
        #[arg(long, default_value = "latest")]
        target: String,
        /// New package directory (receives files/ and changes.json).
        package: PathBuf,
    },
    /// Show the installed snapshot and any unfinished sync.
    Status,
    /// Check installed files and metadata against the installed snapshot.
    Verify,
    /// Preview changes from the configured server, or compare two local-store snapshots.
    Diff {
        /// Local store; omit all positional arguments to compare installed -> server.
        #[arg(requires_all = ["from", "to"], conflicts_with = "target")]
        store: Option<PathBuf>,
        #[arg(requires_all = ["store", "to"])]
        from: Option<Id>,
        #[arg(requires_all = ["store", "from"])]
        to: Option<Id>,
        /// Server snapshot hash or named ref to compare against [default: latest].
        #[arg(long, conflicts_with_all = ["store", "from", "to"])]
        target: Option<String>,
        /// Show different/total chunks and reuse for each changed file.
        #[arg(short, long)]
        verbose: bool,
    },
    /// Remove unreferenced objects from a store (shows what would go unless --apply).
    Gc {
        store: PathBuf,
        #[arg(long)]
        apply: bool,
    },
    /// Show a metadata object of a store.
    Inspect { store: PathBuf, hash: Id },
    /// Show a snapshot's Merkle tree: directories by default, or one file or directory.
    Tree {
        /// File or directory to show [default: the whole tree]. Inside a mersync
        /// directory it is relative to the current directory; with --store, to the root.
        path: Option<PathBuf>,
        /// Snapshot hash or named ref [default: the installed snapshot, or the store's
        /// latest].
        #[arg(long)]
        snapshot: Option<String>,
        /// Read a store directory instead of the current mersync directory's store.
        #[arg(long)]
        store: Option<PathBuf>,
        /// Also list files.
        #[arg(long)]
        files: bool,
        /// Show the full Merkle structure: files and directory pages.
        #[arg(long)]
        all: bool,
        /// Show files with their chunk lists and chunks (may download chunk lists).
        #[arg(long)]
        chunks: bool,
        /// Print full 64-character hashes instead of 12-character prefixes.
        #[arg(long)]
        full_hashes: bool,
        /// Show at most this many directory levels.
        #[arg(long)]
        depth: Option<usize>,
    },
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
            let state = dir.join(STATE_DIR);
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
    fn init(
        dir: &Path,
        url: Option<String>,
        allow_http: bool,
        auth: Option<AuthConfig>,
    ) -> Result<Self> {
        ensure_dir(dir)?;
        let output = dir.canonicalize()?;
        let state = output.join(STATE_DIR);
        let _guard = lock(&state)?;
        let mut config = Config::bind(&state, &output)?;

        if let Some(url) = url {
            if config.url.as_ref() != Some(&url) {
                config.auth = AuthConfig::default();
            }
            config.url = Some(url);
            config.allow_http = allow_http;
        }
        if let Some(auth) = auth {
            config.auth = auth;
        }
        if let Some(url) = &config.url {
            check_url_with_auth(url, config.allow_http, &config.auth)?;
        } else if !config.auth.is_empty() {
            return Err(invalid("configure a store URL before authentication"));
        }
        config.save(&state)?;

        Store::metadata(&state)?;
        Ok(Self {
            output,
            state,
            config,
        })
    }

    /// A source for the configured store, caching metadata in the state directory.
    fn source(&self) -> Result<UrlSource> {
        let url = self.config.url.as_deref().ok_or_else(|| {
            invalid("no store configured; run `mersync init --url URL` in this directory")
        })?;
        UrlSource::with_auth(
            url,
            Store::metadata(&self.state)?,
            self.config.allow_http,
            &self.config.auth,
        )
    }
}

struct Output {
    json: bool,
    quiet: bool,
    no_progress: bool,
}

impl Output {
    /// Print `value` as JSON, or the text produced by `text` (nothing when quiet).
    fn emit(&self, value: serde_json::Value, text: impl FnOnce() -> String) -> Result<()> {
        if self.quiet {
            return Ok(());
        }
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
    let stats = mersync_transport::Progress::default();
    stats.record(ProgressEvent::Phase("resolving target"));
    source.observe_progress(stats.clone());
    let reporter = (!out.no_progress && !out.quiet && !out.json).then(|| {
        let local = dir
            .config
            .url
            .as_deref()
            .is_some_and(|url| url.starts_with("file:"));
        progress::Reporter::start(stats.clone(), local)
    });
    let target = resolve_target(&mut source, target)?;
    stats.record(ProgressEvent::Phase("checking snapshot"));
    let result = mersync_sync::sync_snapshot(&mut source, target, &dir.state, &dir.output)?;
    stats.record(ProgressEvent::Phase("cache cleanup"));
    mersync_sync::gc::collect_metadata_locked(&source.cache)?;
    if result.unchanged {
        stats.record(ProgressEvent::Changes { files: 0, bytes: 0 });
    }
    stats.record(ProgressEvent::Phase("complete"));
    drop(reporter);
    let m = source.metrics();
    let progress = stats.snapshot();
    out.emit(
        json!({"result": result, "http": m, "progress": progress, "seconds": started.elapsed().as_secs_f64()}),
        || {
            let path = dir.output.display();
            if result.unchanged {
                return format!("{path} is up to date at {target}\n");
            }
            let mut s = match result.previous {
                None => format!("Installed {target} into {path}\n"),
                Some(previous) => format!("Updated {path} to {target}\n  from      {previous}\n"),
            };
            let average =
                progress.transferred_bytes() as f64 / started.elapsed().as_secs_f64().max(0.001);
            s += &format!(
                "  changes   {}, {} written\n  transfer  {} ({} average), {} reused locally, {} resumed\n  time      {}\n",
                plural(result.changed_files, "file"),
                bytes(result.bytes_written),
                transfer(&m),
                rate(average),
                bytes(progress.reused_bytes),
                bytes(progress.resumed_bytes),
                elapsed(started),
            );
            s
        },
    )
}

fn clone(
    out: &Output,
    cwd: &Path,
    url: String,
    directory: Option<PathBuf>,
    target: &str,
    remote: auth::RemoteOptions,
    started: Instant,
) -> Result<()> {
    let path = cwd.join(directory.unwrap_or_default());
    if let Some(Config { url: Some(old), .. }) = Config::load(&path.join(STATE_DIR))? {
        return Err(invalid(format!(
            "{} already follows {old}; run `mersync sync` there",
            path.display()
        )));
    }
    // Reject a malformed URL or credential before creating anything.
    let auth = remote.auth.resolve(cwd)?;
    check_url_with_auth(&url, remote.allow_http, &auth.clone().unwrap_or_default())?;
    let dir = Workdir::init(&path, Some(url), remote.allow_http, auth)?;
    sync(out, &dir, target, started)
}

fn init(
    out: &Output,
    cwd: &Path,
    directory: &Path,
    url: Option<String>,
    remote: auth::RemoteOptions,
) -> Result<()> {
    let auth = remote.auth.resolve(cwd)?;
    let dir = Workdir::init(&cwd.join(directory), url, remote.allow_http, auth)?;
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

fn export(
    out: &Output,
    cwd: &Path,
    from: Id,
    target: &str,
    package: &Path,
    started: Instant,
) -> Result<()> {
    let dir = Workdir::find(cwd)?;
    let mut source = dir.source()?;
    let _guard = source.cache.writer_lock()?;
    let target = resolve_target(&mut source, target)?;
    let result = mersync_sync::export_incremental(&mut source, from, target, &dir.state, package)?;
    mersync_sync::gc::collect_metadata_locked(&source.cache)?;
    let m = source.metrics();
    out.emit(
        json!({"result": result, "http": m, "seconds": started.elapsed().as_secs_f64()}),
        || {
            format!(
                "Exported {} ({} of files) to {}\n  from      {from}\n  to        {target}\n  report    {}\n  transfer  {}\n  time      {}\n",
                plural(result.changes, "change"),
                bytes(result.bytes_written),
                package.display(),
                package.join(mersync_sync::REPORT).display(),
                transfer(&m),
                elapsed(started),
            )
        },
    )
}

fn status(out: &Output, cwd: &Path) -> Result<()> {
    let dir = Workdir::find(cwd)?;
    let _guard = lock(&dir.state)?;
    let active = mersync_sync::active_root(&dir.output)?;
    let pending = pending_sync(&dir.state)?;
    out.emit(
        json!({"output": dir.output, "url": dir.config.url, "active": active, "pending": pending.is_some()}),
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
            if let Some(pending) = &pending {
                s += &format!(
                    "An interrupted sync to {} is pending ({}); run `mersync sync` to finish it.\n",
                    pending.target, pending.phase
                );
            }
            s
        },
    )
}

fn verify(out: &Output, cwd: &Path) -> Result<()> {
    let dir = Workdir::find(cwd)?;
    let _guard = lock(&dir.state)?;
    if pending_sync(&dir.state)?.is_some() {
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

/// Compare two snapshots of a local store, or the installed snapshot with `target` on
/// the configured server.
fn diff(
    out: &Output,
    cwd: &Path,
    local: Option<(PathBuf, Id, Id)>,
    target: Option<&str>,
    verbose: bool,
) -> Result<()> {
    if let Some((store, from, to)) = local {
        let mut store = Store::open(cwd.join(store))?;
        let _guard = store.writer_lock()?;
        return diff::print_diff(out, &mut store, from, to, verbose, None);
    }
    let dir = Workdir::find(cwd)?;
    let _guard = lock(&dir.state)?;
    let pending = pending_sync(&dir.state)?;
    let from = mersync_sync::active_root(&dir.output)?
        .or_else(|| pending.as_ref().and_then(|p| p.previous))
        .ok_or_else(|| invalid("no snapshot installed yet; run `mersync sync` first"))?;
    let mut source = dir.source()?;
    let _cache_guard = source.cache.writer_lock()?;
    let to = resolve_target(&mut source, target.unwrap_or("latest"))?;
    let mut source = diff::MetadataOnly(&mut source);
    diff::print_diff(out, &mut source, from, to, verbose, pending.as_ref())
}

/// Show `path` of `snapshot` from a local store, or else from the configured store,
/// defaulting to the installed snapshot.
fn show_tree(
    out: &Output,
    cwd: &Path,
    store: Option<PathBuf>,
    snapshot: Option<&str>,
    path: &Path,
    opt: &tree::TreeOptions,
) -> Result<()> {
    let root = match store {
        Some(store) => {
            let mut store = Store::open(cwd.join(store))?;
            let _guard = store.writer_lock()?;
            let id = resolve_target(&mut store, snapshot.unwrap_or("latest"))?;
            tree::tree_of(&mut store, id, path, opt)?
        }
        None => {
            let dir = Workdir::find(cwd)?;
            let path = tree::path_in_tree(&dir.output, cwd, path)?;
            let mut source = dir.source()?;
            let _guard = source.cache.writer_lock()?;
            let id = match snapshot {
                Some(target) => resolve_target(&mut source, target)?,
                None => match mersync_sync::active_root(&dir.output)? {
                    Some(id) => id,
                    None => source.latest()?,
                },
            };
            tree::tree_of(&mut source, id, &path, opt)?
        }
    };
    out.emit(tree::tree_json(&root), || {
        let mut s = String::new();
        tree::render_tree(&root, "", true, true, opt, &mut s);
        s
    })
}

fn inspect(out: &Output, store: &Path, hash: Id) -> Result<()> {
    let store = Store::open(store)?;
    let _guard = store.writer_lock()?;
    let object = store.object(hash)?;
    out.emit(serde_json::to_value(&object).or_invalid()?, || {
        describe(&object)
    })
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
    let out = Output {
        json: cli.json,
        quiet: cli.quiet,
        no_progress: cli.no_progress,
    };
    let cwd = match cli.dir {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };
    match cli.command {
        Command::Store { command } => store::run(command, &out, &cwd),
        Command::Clone {
            url,
            directory,
            target,
            remote,
        } => clone(&out, &cwd, url, directory, &target, remote, started),
        Command::Init {
            directory,
            url,
            remote,
        } => init(&out, &cwd, &directory, url, remote),
        Command::Sync { target } => sync(&out, &Workdir::find(&cwd)?, &target, started),
        Command::Export {
            from,
            target,
            package,
        } => export(&out, &cwd, from, &target, &cwd.join(package), started),
        Command::Status => status(&out, &cwd),
        Command::Verify => verify(&out, &cwd),
        Command::Diff {
            store,
            from,
            to,
            target,
            verbose,
        } => {
            let local = store.zip(from).zip(to).map(|((s, f), t)| (s, f, t));
            diff(&out, &cwd, local, target.as_deref(), verbose)
        }
        Command::Gc { store, apply } => {
            let command = store::Command::Gc {
                store: Some(store),
                apply,
            };
            store::run(command, &out, &cwd)
        }
        Command::Tree {
            path,
            snapshot,
            store,
            files,
            all,
            chunks,
            full_hashes,
            depth,
        } => {
            let opt = tree::TreeOptions {
                files: files || all || chunks,
                pages: all,
                chunks,
                full_hashes,
                depth,
            };
            let path = path.unwrap_or_default();
            show_tree(&out, &cwd, store, snapshot.as_deref(), &path, &opt)
        }
        Command::Inspect { store, hash } => inspect(&out, &cwd.join(store), hash),
    }
}
/// Traces go to stderr. `--debug` applies to mersync's own crates only (every target
/// starting with `mersync`), keeping HTTP library internals out; without it, warnings
/// are shown unless `--quiet` is given (`RUST_LOG` can still select anything).
fn init_tracing(debug: Option<LevelFilter>, quiet: bool) {
    let filter = match debug {
        Some(level) => EnvFilter::new(format!("warn,mersync={level}")),
        None => EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new(if quiet { "error" } else { "warn" })),
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_timer(uptime())
        .with_ansi(io::stderr().is_terminal())
        .with_writer(progress::log_writer)
        .try_init();
}
fn main() {
    let cli = Cli::parse();
    init_tracing(cli.debug, cli.quiet);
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
