use crate::{
    Output, Workdir,
    auth::RemoteOptions,
    fmt::{bytes, elapsed, plural},
};
use clap::{Args, Subcommand, ValueEnum};
use mersync_core::{Id, OrInvalid, Result, invalid};
use mersync_store::{INDEX_LIST, NamedRef, STORE_CONFIG, Store, StoreConfig, Verify};
use mersync_sync::{resolve_target, tree};
use mersync_transport::{Source, UrlSource};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    time::Instant,
};

#[derive(Clone, Copy, ValueEnum)]
pub enum VerifyExisting {
    /// Read existing objects back and compare their bytes before reuse.
    Full,
    /// Reuse existing objects whose stored length matches, without reading them.
    Fast,
}

/// Overrides shared by init/config/publish. Omitted values keep persisted defaults.
#[derive(Args, Default)]
pub struct ConfigOptions {
    /// Minimum content chunk size, in bytes or with a suffix (e.g. 16KiB).
    #[arg(long, value_parser = parse_size)]
    min_chunk: Option<u64>,
    /// Maximum content chunk size (up to 1MiB).
    #[arg(long, value_parser = parse_size)]
    max_chunk: Option<u64>,
    /// Content-defined boundary mask bits (1-20).
    #[arg(long)]
    mask_bits: Option<u64>,
    /// Maximum new pack size (8MiB-1GiB), including during GC.
    #[arg(long, value_parser = parse_size)]
    max_pack_size: Option<u64>,
    /// Preserve modification times; use --timestamps=false to disable.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    timestamps: Option<bool>,
    /// Directory depth limit (root is 0).
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..), conflicts_with = "no_max_depth")]
    max_depth: Option<u64>,
    /// Clear the configured directory depth limit.
    #[arg(long)]
    no_max_depth: bool,
    /// How existing objects are checked before reuse.
    #[arg(long, value_enum)]
    verify_existing: Option<VerifyExisting>,
}
fn parse_size(value: &str) -> std::result::Result<u64, String> {
    value
        .parse::<bytesize::ByteSize>()
        .map(|n| n.as_u64())
        .map_err(|e| e.to_string())
}
impl ConfigOptions {
    fn has_updates(&self) -> bool {
        self.min_chunk.is_some()
            || self.max_chunk.is_some()
            || self.mask_bits.is_some()
            || self.max_pack_size.is_some()
            || self.timestamps.is_some()
            || self.max_depth.is_some()
            || self.no_max_depth
            || self.verify_existing.is_some()
    }
    fn apply(self, mut config: StoreConfig) -> Result<StoreConfig> {
        if let Some(v) = self.min_chunk {
            config.min_chunk = v;
        }
        if let Some(v) = self.max_chunk {
            config.max_chunk = v;
        }
        if let Some(v) = self.mask_bits {
            config.mask_bits = v;
        }
        if let Some(v) = self.max_pack_size {
            config.max_pack_bytes = v;
        }
        if let Some(v) = self.timestamps {
            config.timestamps = v;
        }
        if let Some(v) = self.max_depth {
            config.max_depth = Some(v as usize);
        }
        if self.no_max_depth {
            config.max_depth = None;
        }
        if let Some(v) = self.verify_existing {
            config.verify_existing = match v {
                VerifyExisting::Full => Verify::Full,
                VerifyExisting::Fast => Verify::Fast,
            };
        }
        config.validate()?;
        Ok(config)
    }
}
fn config_output(out: &Output, store: &Store) -> Result<()> {
    let config = store.config();
    out.emit(json!({"store": store.root, "config": config}), || format!(
        "Store         {}\nChunking      {} min / {} max / {} mask bits\nMax pack      {}\nTimestamps    {}\nMax depth     {}\nVerify        {:?}\n",
        store.root.display(), bytes(config.min_chunk), bytes(config.max_chunk), config.mask_bits,
        bytes(config.max_pack_bytes), config.timestamps,
        config.max_depth.map_or("unlimited".into(), |n| n.to_string()), config.verify_existing))
}

#[derive(Args)]
pub struct ReadSource {
    /// Local store path or source URL; defaults to .mersync/config.json.
    store: Option<PathBuf>,
    /// Override the configured source URL.
    #[arg(long, conflicts_with = "store")]
    url: Option<String>,
    #[command(flatten)]
    remote: RemoteOptions,
}

#[derive(Subcommand)]
#[command(
    after_help = "Omit STORE to use the source configured in the nearest .mersync directory. Versions and refs also accept HTTP(S) URLs; store mutations require a local store. Explicit paths override configuration. For tags, use NAME [--target VERSION] or STORE NAME [VERSION]."
)]
pub enum Command {
    /// Create an empty store with persistent publication defaults.
    Init {
        store: Option<PathBuf>,
        #[command(flatten)]
        options: ConfigOptions,
    },
    /// Show or update persistent publication defaults.
    Config {
        store: Option<PathBuf>,
        #[command(flatten)]
        options: ConfigOptions,
    },
    /// Publish a quiesced source directory into a store.
    Publish {
        source: PathBuf,
        store: Option<PathBuf>,
        /// Create a named version with a UTC creation timestamp.
        #[arg(long)]
        name: Option<String>,
        #[command(flatten)]
        options: ConfigOptions,
    },

    /// Build selective HTTP lookup pages for an existing store.
    Reindex { store: Option<PathBuf> },
    /// List named refs and their creation dates.
    Refs {
        #[command(flatten)]
        source: ReadSource,
    },
    /// Create a named version, protecting its snapshot from cleanup.
    Tag {
        store: Option<PathBuf>,
        name: Option<String>,
        /// Snapshot hash, existing name, or latest [default: latest].
        version: Option<String>,
        /// Snapshot hash or name when tagging the configured store.
        #[arg(long, conflicts_with = "version")]
        target: Option<String>,
    },
    /// Delete a named ref (preview unless --apply); hash retention is independent.
    #[command(allow_missing_positional = true)]
    Untag {
        store: Option<PathBuf>,
        name: String,
        #[arg(long)]
        apply: bool,
    },
    /// Show latest snapshot, retention, indexed size, and pending downloads.
    Status { store: Option<PathBuf> },
    /// List protected snapshots, root hashes, names and creation dates (latest first).
    Versions {
        #[command(flatten)]
        source: ReadSource,
    },
    /// Protect a snapshot from cleanup again, before its objects are collected.
    #[command(allow_missing_positional = true)]
    Retain { store: Option<PathBuf>, hash: Id },
    /// Release an old snapshot for cleanup (preview unless --apply).
    #[command(allow_missing_positional = true)]
    Forget {
        store: Option<PathBuf>,
        hash: Id,
        #[arg(long)]
        apply: bool,
    },
    /// Remove unreachable objects and compact packs (preview unless --apply).
    Gc {
        store: Option<PathBuf>,
        #[arg(long)]
        apply: bool,
    },
}

fn gc(store: &Store, apply: bool, out: &Output) -> Result<()> {
    let result = mersync_sync::gc::collect(store, !apply)?;
    out.emit(serde_json::to_value(&result).or_invalid()?, || {
        let what = format!(
            "{} ({})",
            plural(result.objects, "object"),
            bytes(result.bytes)
        );
        if result.dry_run {
            if result.objects == 0 {
                "Nothing to remove.\n".into()
            } else {
                format!("Would remove {what}; run again with --apply to delete them.\n")
            }
        } else {
            format!("Removed {what}; pack cleanup complete.\n")
        }
    })
}

/// The given store path, or else the local store the current mersync directory follows.
fn store_path(cwd: &Path, store: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(path) = store {
        return Ok(cwd.join(path));
    }
    let dir = Workdir::find(cwd)?;
    let url = dir.config.url.as_deref().ok_or_else(|| {
        invalid("no store configured; specify a store path or run `mersync init --url URL`")
    })?;
    mersync_transport::file_url_path(url)?.ok_or_else(|| {
        invalid(
            "store commands require a local store; specify a store path (the configured URL is not file://)",
        )
    })
}

/// Open an existing store (see `store_path`).
fn open(cwd: &Path, store: Option<PathBuf>) -> Result<Store> {
    Store::open(store_path(cwd, store)?)
}

pub fn run(command: Command, out: &Output, cwd: &Path) -> Result<()> {
    match command {
        Command::Versions { source } => read_source(source, true, out, cwd),
        Command::Refs { source } => read_source(source, false, out, cwd),
        Command::Publish {
            source,
            store,
            name,
            options,
        } => publish(
            out,
            &cwd.join(source),
            &store_path(cwd, store)?,
            name,
            options,
        ),
        Command::Init { store, options } => init(out, &store_path(cwd, store)?, options),
        Command::Config { store, options } => {
            let mut store = open(cwd, store)?;
            let _guard = store.writer_lock()?;
            if options.has_updates() {
                let config = options.apply(store.config().clone())?;
                store.save_config(config)?;
            }
            config_output(out, &store)
        }
        Command::Reindex { store } => {
            let store = open(cwd, store)?;
            let _guard = store.writer_lock()?;
            let root = store.rebuild_lookup()?;
            store.write_ref_catalog()?;
            out.emit(json!({"lookup": root}), || {
                format!("Built selective lookup {root}.\n")
            })
        }
        Command::Tag {
            store,
            name,
            version,
            target,
        } => {
            // A single argument is the name in the configured store; the
            // STORE NAME [VERSION] syntax remains for multiple arguments.
            let (store, name) = match (store, name) {
                (store, Some(name)) => (store, name),
                (Some(name), None) => (
                    None,
                    name.into_os_string()
                        .into_string()
                        .map_err(|_| invalid("invalid ref name"))?,
                ),
                (None, None) => return Err(invalid("a ref name is required")),
            };
            let target = target.or(version).unwrap_or_else(|| "latest".into());
            tag(out, open(cwd, store)?, &name, &target)
        }
        Command::Untag { store, name, apply } => {
            let store = open(cwd, store)?;
            let _guard = store.writer_lock()?;
            let value = store.named_ref(&name)?;
            if store.has_pending()? {
                return Err(invalid("cannot delete refs while downloads are pending"));
            }
            if apply {
                store.delete_ref(&name)?;
            }
            out.emit(json!({"ref": value, "dry_run": !apply}), || {
                if apply { format!("Deleted ref {name}; hash retention and latest still protect their snapshots.\n") }
                else { format!("Would delete ref {name}; run again with --apply.\n") }
            })
        }
        Command::Status { store } => status(out, open(cwd, store)?),
        Command::Retain { store, hash } => {
            let store = open(cwd, store)?;
            let _guard = store.writer_lock()?;
            // Validate reachability before protecting a previously released version.
            mersync_sync::gc::check_snapshot(&store, hash)?;
            store.retain(hash)?;
            out.emit(json!({"snapshot": hash, "retained": true}), || {
                format!("Retained snapshot {hash}.\n")
            })
        }
        Command::Forget { store, hash, apply } => {
            let store = open(cwd, store)?;
            let _guard = store.writer_lock()?;
            if store.latest_opt()? == Some(hash) {
                return Err(invalid("cannot forget the latest snapshot"));
            }
            if !store.retained()?.contains(&hash) {
                return Err(invalid("snapshot is not retained"));
            }
            if store.has_pending()? {
                return Err(invalid(
                    "cannot forget snapshots while downloads are pending",
                ));
            }
            if apply {
                store.forget(hash)?;
            }
            out.emit(json!({"snapshot": hash, "dry_run": !apply, "retained": !apply}), || {
                if apply { format!("Released snapshot {hash}; run `mersync store gc` with the store path to preview cleanup.\n") }
                else { format!("Would release snapshot {hash}; run again with --apply. Objects remain until garbage collection.\n") }
            })
        }
        Command::Gc { store, apply } => gc(&open(cwd, store)?, apply, out),
    }
}

fn publish(
    out: &Output,
    source: &Path,
    store_path: &Path,
    name: Option<String>,
    options: ConfigOptions,
) -> Result<()> {
    let started = Instant::now();
    let store = Store::new(store_path)?;
    let config = options.apply(store.config().clone())?;
    let store = store.with_config(config.clone())?;
    let opt = mersync_publisher::Options {
        params: config.params(),
        timestamps: config.timestamps,
        max_depth: config.max_depth,
    };
    let id = mersync_publisher::publish_named(source, &store, opt, name.as_deref())?;
    out.emit(
        json!({"root": id, "seconds": started.elapsed().as_secs_f64()}),
        || {
            format!(
                "Published snapshot {id}\n  from  {}\n  into  {}\n  time  {}\n",
                source.display(),
                store_path.display(),
                elapsed(started)
            )
        },
    )
}

fn init(out: &Output, path: &Path, options: ConfigOptions) -> Result<()> {
    let config = options.apply(StoreConfig::default())?;
    let _guard = mersync_store::lock(&path.join("private"))?;
    if path.join(INDEX_LIST).exists() || path.join(STORE_CONFIG).exists() {
        return Err(invalid(
            "store already exists; use `mersync store config` to change its defaults",
        ));
    }
    let mut store = Store::new(path)?;
    store.save_config(config)?;
    store.write_ref_catalog()?;
    config_output(out, &store)
}

fn tag(out: &Output, mut store: Store, name: &str, target: &str) -> Result<()> {
    let _guard = store.writer_lock()?;
    store.check_new_ref(name)?;
    let id = resolve_target(&mut store, target)?;
    mersync_sync::gc::check_snapshot(&store, id)?;
    let value = store.create_ref(name, id)?;
    out.emit(json!(value), || {
        format!(
            "Created {} at {}\n  snapshot {}\n",
            value.name, value.created_at, id
        )
    })
}

fn status(out: &Output, mut store: Store) -> Result<()> {
    let _guard = store.writer_lock()?;
    let latest = store.latest_opt()?;
    let mut retained = store.retained()?;
    retained.sort();
    retained.dedup();
    let refs = store.named_refs()?.len();
    let (objects, size) = store.pack_stats()?;
    let packs = store.pack_list()?.len();
    let indexes = store.index_list()?.len();
    let pending = store.has_pending()?;
    let root = latest
        .map(|id| tree::snapshot(&mut store, id).map(|(root, _)| root))
        .transpose()?;
    out.emit(json!({"store": store.root, "latest": latest, "root": root,
        "config": store.config(), "retained": retained.len(), "named_refs": refs, "objects": objects, "bytes": size,
        "packs": packs, "indexes": indexes, "pending": pending}), || {
        format!("Store      {}\nLatest     {}\nRoot       {}\nRetained   {} snapshots\nNamed refs {refs}\nObjects    {} ({}, indexed payload)\nPacks      {packs}\nIndexes    {indexes}\nPending    {}\n",
            store.root.display(), latest.map_or("(none)".into(), |id| id.to_string()),
            root.map_or("(none)".into(), |id| id.to_string()), retained.len(), objects,
            bytes(size), if pending { "yes (cleanup blocked)" } else { "no" })
    })
}

fn list_refs(out: &Output, refs: &[NamedRef]) -> Result<()> {
    out.emit(json!({"refs": refs}), || {
        if refs.is_empty() {
            return "No named refs.\n".into();
        }
        refs.iter()
            .map(|r| format!("{}  {}  {}\n", r.name, r.snapshot, r.created_at))
            .collect()
    })
}

/// List protected snapshots (the latest first) with their roots and names.
fn list_versions(
    out: &Output,
    source: &mut dyn Source,
    latest: Option<Id>,
    retained: &[Id],
    refs: &[NamedRef],
) -> Result<()> {
    let mut ids: Vec<Id> = retained
        .iter()
        .copied()
        .chain(refs.iter().map(|r| r.snapshot))
        .chain(latest)
        .collect();
    ids.sort_by_key(|id| (Some(*id) != latest, *id));
    ids.dedup();
    let mut rows = Vec::new();
    let mut text = String::new();
    for id in ids {
        let (root, _) = tree::snapshot(source, id)?;
        let is_latest = Some(id) == latest;
        let names: Vec<_> = refs.iter().filter(|r| r.snapshot == id).collect();
        for r in &names {
            text += &format!("{}  created {}\n", r.name, r.created_at);
        }
        rows.push(json!({"snapshot": id, "root": root, "latest": is_latest,
                    "refs": names, "retained": retained.contains(&id)}));
        text += &format!(
            "{id}{}\n  root {root}\n",
            if is_latest { " (latest)" } else { "" }
        );
    }
    if rows.is_empty() {
        text = "No published snapshots.\n".into();
    }
    out.emit(json!({"versions": rows}), || text)
}

fn read_source(options: ReadSource, versions: bool, out: &Output, cwd: &Path) -> Result<()> {
    let explicit = options.url.or_else(|| {
        options
            .store
            .as_ref()
            .and_then(|p| p.to_str())
            .filter(|p| p.contains("://"))
            .map(str::to_owned)
    });
    if explicit.is_none()
        && let Some(path) = options.store
    {
        let mut store = Store::open(cwd.join(path))?;
        let _guard = store.writer_lock()?;
        let refs = store.named_refs()?;
        if !versions {
            return list_refs(out, &refs);
        }
        let (latest, retained) = (store.latest_opt()?, store.retained()?);
        return list_versions(out, &mut store, latest, &retained, &refs);
    }
    // Explicit URLs use only explicitly supplied credentials. Implicit sources
    // inherit the clone's URL, HTTP permission, and authentication together.
    let RemoteOptions { allow_http, auth } = options.remote;
    let temporary;
    let mut source = if let Some(url) = explicit {
        temporary = tempfile::tempdir()?;
        let cache = Store::metadata(temporary.path())?;
        UrlSource::with_auth(
            &url,
            cache,
            allow_http,
            &auth.resolve(cwd)?.unwrap_or_default(),
        )?
    } else {
        let mut dir = Workdir::find(cwd)?;
        dir.config.allow_http |= allow_http;
        if let Some(auth) = auth.resolve(cwd)? {
            dir.config.auth = auth;
        }
        dir.source()?
    };
    let _guard = source.cache.writer_lock()?;
    let catalog = source.ref_catalog()?;
    if versions {
        list_versions(
            out,
            &mut source,
            catalog.latest,
            &catalog.retained,
            &catalog.refs,
        )
    } else {
        list_refs(out, &catalog.refs)
    }
}
