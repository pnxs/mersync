mod auth;
mod progress;
mod store;

use bytesize::ByteSize;
use clap::{Parser, Subcommand};
use mersync_core::{Id, Kind, Object, OrInvalid, Result, invalid};
use mersync_store::{Store, ensure_dir, lock};
use mersync_sync::{Config, STATE_DIR, tree::Operation};
use mersync_transport::{AuthConfig, Metrics, Source, UrlSource, check_url, check_url_with_auth};
use serde_json::json;
use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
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
        /// Permit a plain http:// URL.
        #[arg(long)]
        allow_http: bool,
        #[command(flatten)]
        auth: auth::AuthOptions,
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
        #[command(flatten)]
        auth: auth::AuthOptions,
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
        /// Snapshot hash [default: the installed snapshot, or the store's latest].
        #[arg(long)]
        snapshot: Option<Id>,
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

    /// Returns the configured source URL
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

fn resolve_target(source: &mut UrlSource, target: &str) -> Result<Id> {
    if target == "latest" {
        source.latest()
    } else {
        match target.parse() {
            Ok(id) => Ok(id),
            Err(_) => source.named_target(target),
        }
    }
}

fn bytes(n: u64) -> String {
    ByteSize(n).display().iec().to_string()
}

fn elapsed(started: Instant) -> humantime::FormattedDuration {
    let duration = started.elapsed();
    humantime::format_duration(Duration::new(
        duration.as_secs(),
        duration.subsec_millis() * 1_000_000,
    ))
}

fn plural(n: u64, word: &str) -> String {
    match (n, word.strip_suffix('y')) {
        (1, _) => format!("{n} {word}"),
        (_, Some(stem)) => format!("{n} {stem}ies"),
        (_, None) => format!("{n} {word}s"),
    }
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
    stats.record(mersync_transport::ProgressEvent::Phase("resolving target"));
    source.observe_progress(stats.clone());
    let reporter = (!out.no_progress && !out.quiet && !out.json).then(|| {
        progress::Reporter::start(
            stats.clone(),
            dir.config
                .url
                .as_deref()
                .is_some_and(|url| url.starts_with("file:")),
        )
    });
    let target = resolve_target(&mut source, target)?;
    stats.record(mersync_transport::ProgressEvent::Phase("checking snapshot"));
    let result = mersync_sync::sync_snapshot(&mut source, target, &dir.state, &dir.output)?;
    stats.record(mersync_transport::ProgressEvent::Phase("cache cleanup"));
    mersync_sync::gc::collect_metadata_locked(&source.cache)?;
    if result.unchanged {
        stats.record(mersync_transport::ProgressEvent::Changes { files: 0, bytes: 0 });
    }
    stats.record(mersync_transport::ProgressEvent::Phase("complete"));
    drop(reporter);
    let m = &source.metrics;
    out.emit(
        json!({"result": result, "http": m, "progress": stats.snapshot(), "seconds": started.elapsed().as_secs_f64()}),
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
                format_args!("{} ({}/s average), {} reused locally, {} resumed", transfer(m), bytes((stats.snapshot().transferred_bytes() as f64 / started.elapsed().as_secs_f64().max(0.001)) as u64), bytes(stats.snapshot().reused_bytes), bytes(stats.snapshot().resumed_bytes)),
                elapsed(started),
            );
            s
        },
    )
}

/// Preview reads exact metadata ranges, without speculative reads of nearby
/// payload or changes to installed/pending roots.
struct MetadataOnly<'a>(&'a mut dyn Source);
impl Source for MetadataOnly<'_> {
    fn object(&mut self, id: Id) -> Result<Object> {
        self.0.object(id)
    }
    fn latest(&mut self) -> Result<Id> {
        self.0.latest()
    }
    fn data(&mut self, _id: Id, _length: u64) -> Result<Vec<u8>> {
        Err(invalid("diff must not read file contents"))
    }
}

fn print_diff(
    out: &Output,
    store: &mut dyn Source,
    from: Id,
    to: Id,
    verbose: bool,
    pending: Option<&mersync_sync::PendingSync>,
) -> Result<()> {
    mersync_sync::tree::validate_hardlink_groups(store, to)?;
    let mut w = io::stdout().lock();
    if out.json {
        let version = mersync_sync::tree::REPORT_VERSION;
        write!(
            w,
            "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\","
        )?;
        if let Some(pending) = pending {
            write!(w, "\"pending_sync\":")?;
            serde_json::to_writer(&mut w, pending).or_invalid()?;
            write!(w, ",")?;
        }
        write!(w, "\"changes\":[")?;
    } else if let Some(pending) = pending.filter(|_| !out.quiet) {
        writeln!(w, "Snapshot baseline: {from}\nComparison target: {to}")?;
        writeln!(w, "Pending sync: {} ({})", pending.target, pending.phase)?;
        writeln!(
            w,
            "Comparing snapshots; current files may reflect an incomplete sync."
        )?;
    }
    let mut count = 0u64;
    let mut summary = mersync_sync::tree::ChunkDiff::default();
    mersync_sync::tree::diff_with_source(store, from, to, |source, c| {
        let chunks = if verbose && c.kind == Kind::File {
            Some(mersync_sync::tree::chunk_diff(source, c.old, c.new)?)
        } else {
            None
        };
        if let Some(chunks) = &chunks {
            for (total, value) in [
                (&mut summary.old_total, chunks.old_total),
                (&mut summary.total, chunks.total),
                (&mut summary.different, chunks.different),
                (&mut summary.reused, chunks.reused),
                (&mut summary.old_bytes, chunks.old_bytes),
                (&mut summary.total_bytes, chunks.total_bytes),
                (&mut summary.different_bytes, chunks.different_bytes),
                (&mut summary.reused_bytes, chunks.reused_bytes),
            ] {
                *total = total
                    .checked_add(value)
                    .ok_or_else(|| invalid("chunk summary overflow"))?;
            }
        }
        // Quiet still walks both trees so problems surface as errors.
        if out.json {
            if count > 0 {
                write!(w, ",")?;
            }
            if let Some(chunks) = &chunks {
                let mut value = serde_json::to_value(&c).or_invalid()?;
                value["chunks"] = serde_json::to_value(chunks).or_invalid()?;
                serde_json::to_writer(&mut w, &value).or_invalid()?;
            } else {
                serde_json::to_writer(&mut w, &c).or_invalid()?;
            }
        } else if !out.quiet {
            let mark = match c.operation {
                Operation::Add => '+',
                Operation::Update => '~',
                Operation::Delete => '-',
            };
            let slash = if c.kind == Kind::Directory { "/" } else { "" };
            let path = if c.path.is_empty() { "." } else { &c.path };
            write!(w, "{mark} {path}{slash}")?;
            if let Some(chunks) = chunks {
                if c.operation == Operation::Delete {
                    write!(
                        w,
                        "  [chunks: {} removed; total {} -> 0]",
                        chunks.old_total, chunks.old_total
                    )?;
                } else {
                    write!(
                        w,
                        "  [chunks: {}/{} different, {} reused",
                        chunks.different, chunks.total, chunks.reused
                    )?;
                    if chunks.total > 0 {
                        write!(
                            w,
                            " ({:.1}%)",
                            100.0 * chunks.reused as f64 / chunks.total as f64
                        )?;
                    }
                    write!(w, "; total {} -> {}]", chunks.old_total, chunks.total)?;
                }
                write!(
                    w,
                    "  [data: {} different, {} reused; total {} -> {}]",
                    bytes(chunks.different_bytes),
                    bytes(chunks.reused_bytes),
                    bytes(chunks.old_bytes),
                    bytes(chunks.total_bytes)
                )?;
            }
            writeln!(w)?;
        }
        count += 1;
        Ok(())
    })?;
    if out.json {
        write!(w, "]")?;
        if verbose {
            write!(w, ",\"chunk_summary\":")?;
            serde_json::to_writer(&mut w, &summary).or_invalid()?;
        }
        writeln!(w, "}}")?;
    } else if !out.quiet {
        writeln!(w, "{}", plural(count, "change"))?;
        if verbose {
            write!(
                w,
                "Chunks (changed files): {}/{} different, {} reused",
                summary.different, summary.total, summary.reused
            )?;
            if summary.total > 0 {
                write!(
                    w,
                    " ({:.1}%)",
                    100.0 * summary.reused as f64 / summary.total as f64
                )?;
            }
            writeln!(w, "; total {} -> {}", summary.old_total, summary.total)?;
            write!(
                w,
                "Data (changed files): {} different, {} reused",
                bytes(summary.different_bytes),
                bytes(summary.reused_bytes)
            )?;
            if summary.total_bytes > 0 {
                write!(
                    w,
                    " ({:.1}%)",
                    100.0 * summary.reused_bytes as f64 / summary.total_bytes as f64
                )?;
            }
            writeln!(
                w,
                "; total {} -> {}",
                bytes(summary.old_bytes),
                bytes(summary.total_bytes)
            )?;
            writeln!(
                w,
                "Estimated content download: {} (excludes metadata and protocol overhead)",
                bytes(summary.different_bytes)
            )?;
        }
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

/// One node of the Merkle tree as printed by `tree`.
struct Node {
    /// Entry name within its directory (absent for pages and chunk nodes).
    name: Option<String>,
    kind: &'static str,
    id: Id,
    detail: String,
    children: Vec<Node>,
}
struct TreeOptions {
    /// List files, not only directories.
    files: bool,
    /// Show directory pages as nodes (the raw Merkle structure).
    pages: bool,
    /// Show chunk lists and chunks below files.
    chunks: bool,
    full_hashes: bool,
    depth: Option<usize>,
}
impl TreeOptions {
    fn hash(&self, id: &Id) -> String {
        let h = id.to_string();
        if self.full_hashes {
            h
        } else {
            h[..12].to_owned()
        }
    }
}
fn leaf(name: Option<String>, kind: &'static str, id: Id, detail: String) -> Node {
    Node {
        name,
        kind,
        id,
        detail,
        children: vec![],
    }
}
fn snapshot_node(source: &mut dyn Source, id: Id, below: Node) -> Result<Node> {
    let Object::Snapshot {
        params, hardlinks, ..
    } = source.object(id)?
    else {
        return Err(invalid("expected Snapshot"));
    };
    let mut node = leaf(
        None,
        "snapshot",
        id,
        format!(
            "chunks {}-{}, mask {} bits{}",
            bytes(params.min),
            bytes(params.max),
            params.mask_bits,
            if hardlinks { ", hardlinks" } else { "" }
        ),
    );
    node.children.push(below);
    Ok(node)
}
/// A directory: its subdirectories (and files if requested), or with `pages` its raw
/// page objects. `level` counts directory levels below the shown root.
fn dir_node(
    source: &mut dyn Source,
    id: Id,
    name: Option<String>,
    level: usize,
    opt: &TreeOptions,
) -> Result<Node> {
    let expand = opt.depth.is_none_or(|d| level < d);
    if opt.pages {
        let Object::Directory { entries, pages, .. } = source.object(id)? else {
            return Err(invalid("expected Directory"));
        };
        let kind = if name.is_some() { "dir" } else { "page" };
        let detail = if pages.is_empty() {
            plural(entries.len() as u64, "entry")
        } else {
            plural(pages.len() as u64, "page")
        };
        let mut node = leaf(name, kind, id, detail);
        if expand {
            for page in pages {
                node.children
                    .push(dir_node(source, page, None, level, opt)?);
            }
            for e in entries {
                node.children.push(entry_node(source, e, level, opt)?);
            }
        }
        return Ok(node);
    }
    // Prefetching would fetch file objects that a directories-only view never shows.
    let mut dir = mersync_sync::tree::Directory::open(source, id, opt.files)?;
    let (mut files, mut dirs, mut children) = (0u64, 0u64, vec![]);
    let mut parents = std::collections::BTreeSet::new();
    while let Some(e) = dir.next(source)? {
        match e.kind {
            Kind::Directory => dirs += 1,
            Kind::File => files += 1,
        }
        if let Some((parent, _)) = e.name.rsplit_once('/') {
            parents.insert(parent.to_owned());
        }
        if expand && (e.kind == Kind::Directory || opt.files) {
            children.push(entry_node(source, e, level, opt)?);
        }
    }
    // A directory published at the depth limit lists its whole subtree; its
    // subdirectories' contents appear in that listing rather than below them.
    for child in &mut children {
        if child.name.as_ref().is_some_and(|n| parents.contains(n)) {
            child.detail = "contents listed in its parent".into();
        }
    }
    let mut detail = format!("{}, {}", plural(dirs, "directory"), plural(files, "file"));
    if !parents.is_empty() {
        detail += " in its whole subtree";
    }
    let mut node = leaf(name, "dir", id, detail);
    node.children = children;
    Ok(node)
}
fn entry_node(
    source: &mut dyn Source,
    e: mersync_core::Entry,
    level: usize,
    opt: &TreeOptions,
) -> Result<Node> {
    let mut node = match e.kind {
        Kind::Directory => dir_node(source, e.id, Some(e.name), level + 1, opt)?,
        Kind::File => file_node(source, e.id, Some(e.name), opt.chunks, opt)?,
    };
    if let Some(anchor) = e.hardlink {
        node.detail += &format!(", linked to {anchor}");
    }
    Ok(node)
}
fn file_node(
    source: &mut dyn Source,
    id: Id,
    name: Option<String>,
    chunks: bool,
    opt: &TreeOptions,
) -> Result<Node> {
    let Object::File {
        size, digest, tree, ..
    } = source.object(id)?
    else {
        return Err(invalid("expected File"));
    };
    let mut node = leaf(name, "file", id, bytes(size));
    if chunks {
        node.detail += &format!(", digest {}", opt.hash(&digest));
        if let Some(tree) = tree {
            node.children.push(chunk_node(source, tree, &mut 0)?);
        }
    }
    Ok(node)
}
/// A chunk list node; `offset` tracks each chunk's byte position in the file.
fn chunk_node(source: &mut dyn Source, id: Id, offset: &mut u64) -> Result<Node> {
    let Object::ChunkListNode { leaves, branches } = source.object(id)? else {
        return Err(invalid("expected chunk list"));
    };
    let mut node = leaf(
        None,
        "chunks",
        id,
        plural((leaves.len() + branches.len()) as u64, "entry"),
    );
    for b in branches {
        node.children.push(chunk_node(source, b.id, offset)?);
    }
    for c in leaves {
        let detail = format!("{} at {offset}", bytes(c.length));
        *offset += c.length;
        node.children.push(leaf(None, "chunk", c.id, detail));
    }
    Ok(node)
}
/// `path` given on the command line, as a path relative to the tree root: relative
/// paths start at the current directory's position inside the tree.
fn path_in_tree(output: &Path, cwd: &Path, path: &Path) -> Result<PathBuf> {
    let outside = || {
        invalid(format!(
            "{} is outside {}",
            path.display(),
            output.display()
        ))
    };
    let start = if path.is_absolute() {
        PathBuf::new()
    } else {
        cwd.canonicalize()?
            .strip_prefix(output)
            .map_err(|_| outside())?
            .to_owned()
    };
    let path = if path.is_absolute() {
        path.strip_prefix(output).map_err(|_| outside())?
    } else {
        path
    };
    let mut parts: Vec<std::ffi::OsString> = start.iter().map(Into::into).collect();
    for component in path.components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part.into()),
            std::path::Component::ParentDir => {
                parts.pop().ok_or_else(outside)?;
            }
            _ => {}
        }
    }
    Ok(parts.iter().collect())
}
/// Show `path` (relative to the snapshot root) of snapshot `id`.
fn tree_of(source: &mut dyn Source, id: Id, path: &Path, opt: &TreeOptions) -> Result<Node> {
    let (root, _) = mersync_sync::tree::snapshot(source, id)?;
    let parts: Vec<&str> = path
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(p) => p.to_str(),
            _ => None,
        })
        .collect();
    if parts.is_empty() {
        let node = dir_node(source, root, Some("/".into()), 0, opt)?;
        return snapshot_node(source, id, node);
    }
    let missing = || invalid(format!("{} is not in snapshot {id}", path.display()));
    let (mut dir, mut rest) = (root, parts.join("/"));
    loop {
        // An entry may name the whole remaining path (inside a listing published at the
        // depth limit) or a directory to descend into.
        let mut listing = mersync_sync::tree::Directory::open(source, dir, false)?;
        let mut next = None;
        while let Some(e) = listing.next(source)? {
            if e.name == rest {
                return match e.kind {
                    Kind::File => {
                        file_node(source, e.id, Some(path.display().to_string()), true, opt)
                    }
                    Kind::Directory => {
                        dir_node(source, e.id, Some(path.display().to_string()), 0, opt)
                    }
                };
            }
            if e.kind == Kind::Directory && rest.starts_with(&format!("{}/", e.name)) {
                next = Some(e);
            }
        }
        let e = next.ok_or_else(missing)?;
        rest = rest[e.name.len() + 1..].to_owned();
        dir = e.id;
    }
}
fn render_tree(
    node: &Node,
    prefix: &str,
    last: bool,
    top: bool,
    opt: &TreeOptions,
    out: &mut String,
) {
    let branch = if top {
        ""
    } else if last {
        "└── "
    } else {
        "├── "
    };
    let name = node
        .name
        .as_deref()
        .map_or(String::new(), |n| format!("{n}  "));
    out.push_str(&format!(
        "{prefix}{branch}{name}{} {}  {}\n",
        node.kind,
        opt.hash(&node.id),
        node.detail
    ));
    let prefix = if top {
        prefix.to_owned()
    } else {
        format!("{prefix}{}", if last { "    " } else { "│   " })
    };
    for (i, child) in node.children.iter().enumerate() {
        render_tree(
            child,
            &prefix,
            i + 1 == node.children.len(),
            false,
            opt,
            out,
        );
    }
}
fn tree_json(node: &Node) -> serde_json::Value {
    json!({
        "name": node.name,
        "kind": node.kind,
        "id": node.id,
        "detail": node.detail,
        "children": node.children.iter().map(tree_json).collect::<Vec<_>>(),
    })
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
    let here = |path: PathBuf| {
        if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        }
    };
    match cli.command {
        Command::Store { command } => store::run(command, &out, &cwd),
        Command::Clone {
            url,
            directory,
            target,
            allow_http,
            auth,
        } => {
            let path = here(directory.unwrap_or_default());
            if let Some(Config { url: Some(old), .. }) = Config::load(&path.join(STATE_DIR))? {
                return Err(invalid(format!(
                    "{} already follows {old}; run `mersync sync` there",
                    path.display()
                )));
            }
            // Reject a malformed URL before creating anything.
            check_url(&url, allow_http)?;
            let dir = Workdir::init(&path, Some(url), allow_http, auth.resolve(&cwd)?)?;
            sync(&out, &dir, &target, started)
        }
        Command::Init {
            directory,
            url,
            allow_http,
            auth,
        } => {
            let dir = Workdir::init(&here(directory), url, allow_http, auth.resolve(&cwd)?)?;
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
            let target = resolve_target(&mut source, &target)?;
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
                        elapsed(started),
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
        Command::Diff {
            store,
            from,
            to,
            target,
            verbose,
        } => {
            if let (Some(store), Some(from), Some(to)) = (store, from, to) {
                let mut store = Store::open(here(store))?;
                let _guard = store.writer_lock()?;
                print_diff(&out, &mut store, from, to, verbose, None)
            } else {
                let dir = Workdir::find(&cwd)?;
                let _guard = lock(&dir.state)?;
                let pending = mersync_sync::pending_sync(&dir.state)?;
                let from = mersync_sync::active_root(&dir.output)?
                    .or_else(|| pending.as_ref().and_then(|p| p.previous))
                    .ok_or_else(|| {
                        invalid("no snapshot installed yet; run `mersync sync` first")
                    })?;
                let mut source = dir.source()?;
                let _cache_guard = source.cache.writer_lock()?;
                let to = resolve_target(&mut source, target.as_deref().unwrap_or("latest"))?;
                print_diff(
                    &out,
                    &mut MetadataOnly(&mut source),
                    from,
                    to,
                    verbose,
                    pending.as_ref(),
                )
            }
        }
        Command::Gc { store, apply } => store::gc(&Store::open(here(store))?, apply, &out),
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
            let opt = TreeOptions {
                files: files || all || chunks,
                pages: all,
                chunks,
                full_hashes,
                depth,
            };
            let path = path.unwrap_or_default();
            let root = match store {
                Some(store) => {
                    let mut store = Store::open(here(store))?;
                    let _guard = store.writer_lock()?;
                    let id = match snapshot {
                        Some(id) => id,
                        None => store.latest()?,
                    };
                    tree_of(&mut store, id, &path, &opt)?
                }
                None => {
                    let dir = Workdir::find(&cwd)?;
                    let path = path_in_tree(&dir.output, &cwd, &path)?;
                    let mut source = dir.source()?;
                    let _guard = source.cache.writer_lock()?;
                    let id = match snapshot.or(mersync_sync::active_root(&dir.output)?) {
                        Some(id) => id,
                        None => source.latest()?,
                    };
                    tree_of(&mut source, id, &path, &opt)?
                }
            };
            out.emit(tree_json(&root), || {
                let mut s = String::new();
                render_tree(&root, "", true, true, &opt, &mut s);
                s
            })
        }
        Command::Inspect { store, hash } => {
            let store = Store::open(here(store))?;
            let _guard = store.writer_lock()?;
            let object = store.object(hash)?;
            out.emit(serde_json::to_value(&object).or_invalid()?, || {
                describe(&object)
            })
        }
    }
}
/// Traces go to stderr. `--debug` applies to mersync's own crates only, keeping HTTP
/// library internals out; without it, warnings are shown unless `--quiet` is given
/// (`RUST_LOG` can still select anything).
fn init_tracing(debug: Option<LevelFilter>, quiet: bool) {
    let filter = match debug {
        Some(level) => EnvFilter::new(
            [
                "cli",
                "core",
                "chunker",
                "store",
                "publisher",
                "transport",
                "sync",
            ]
            .iter()
            .fold("warn".to_owned(), |f, c| format!("{f},mersync_{c}={level}")),
        ),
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
