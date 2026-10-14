use super::elapsed;
use super::{
    Id, Object, OrInvalid, Output, Path, PathBuf, Result, Store, bytes, invalid, json, plural,
};
use clap::{Args, Subcommand, ValueEnum};
use mersync_store::{INDEX_LIST, STORE_CONFIG, StoreConfig, Verify};
use std::time::Instant;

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

#[derive(Subcommand)]
pub enum Command {
    /// Create an empty store with persistent publication defaults.
    Init {
        store: PathBuf,
        #[command(flatten)]
        options: ConfigOptions,
    },
    /// Show or update persistent publication defaults.
    Config {
        store: PathBuf,
        #[command(flatten)]
        options: ConfigOptions,
    },
    /// Publish a quiesced source directory into a store.
    Publish {
        source: PathBuf,
        store: PathBuf,
        /// Create a named version with a UTC creation timestamp.
        #[arg(long)]
        name: Option<String>,
        #[command(flatten)]
        options: ConfigOptions,
    },

    /// Build selective HTTP lookup pages for an existing store.
    Reindex { store: PathBuf },
    /// List named refs and their creation dates.
    Refs { store: PathBuf },
    /// Create a named version, protecting its snapshot from cleanup.
    Tag {
        store: PathBuf,
        name: String,
        /// Snapshot hash, existing name, or latest [default: latest].
        version: Option<String>,
        /// Alternative to the positional version argument.
        #[arg(long, value_name = "HASH_OR_NAME", conflicts_with = "version")]
        target: Option<String>,
    },
    /// Delete a named ref (preview unless --apply); hash retention is independent.
    Untag {
        store: PathBuf,
        name: String,
        #[arg(long)]
        apply: bool,
    },
    /// Show latest snapshot, retention, indexed size, and pending downloads.
    Status { store: PathBuf },
    /// List protected snapshots, root hashes, names and creation dates (latest first).
    Versions { store: PathBuf },
    /// Protect a snapshot from cleanup again, before its objects are collected.
    Retain { store: PathBuf, hash: Id },
    /// Release an old snapshot for cleanup (preview unless --apply).
    Forget {
        store: PathBuf,
        hash: Id,
        #[arg(long)]
        apply: bool,
    },
    /// Remove unreachable objects and compact packs (preview unless --apply).
    Gc {
        store: PathBuf,
        #[arg(long)]
        apply: bool,
    },
}

pub fn gc(store: &Store, apply: bool, out: &Output) -> Result<()> {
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

pub fn run(command: Command, out: &Output, cwd: &Path) -> Result<()> {
    let started = Instant::now();
    let here = |path: PathBuf| cwd.join(path);
    if let Command::Publish {
        source,
        store,
        name,
        options,
    } = command
    {
        let (source, store_path) = (here(source), here(store));
        let store = Store::new(&store_path)?;
        let config = options.apply(store.config().clone())?;
        let store = store.with_config(config.clone())?;
        let id = mersync_publisher::publish_named(
            &source,
            &store,
            mersync_publisher::Options {
                params: config.params(),
                timestamps: config.timestamps,
                max_depth: config.max_depth,
            },
            name.as_deref(),
        )?;
        return out.emit(
            json!({"root": id, "seconds": started.elapsed().as_secs_f64()}),
            || {
                format!(
                    "Published snapshot {id}\n  from  {}\n  into  {}\n  time  {}\n",
                    source.display(),
                    store_path.display(),
                    elapsed(started)
                )
            },
        );
    }
    if let Command::Init { store, options } = command {
        let path = here(store);
        let config = options.apply(StoreConfig::default())?;
        if path.join(INDEX_LIST).exists() || path.join(STORE_CONFIG).exists() {
            return Err(invalid(
                "store already exists; use `mersync store config` to change its defaults",
            ));
        }
        let mut store = Store::new(&path)?;
        let _guard = store.writer_lock()?;
        if path.join(STORE_CONFIG).exists() || store.has_latest() || !store.index_list()?.is_empty()
        {
            return Err(invalid("store was initialized or published concurrently"));
        }
        store.save_config(config)?;
        return config_output(out, &store);
    }
    if let Command::Config { store, options } = command {
        let mut store = Store::open(here(store))?;
        let _guard = store.writer_lock()?;
        if options.has_updates() {
            let config = options.apply(store.config().clone())?;
            store.save_config(config)?;
        }
        return config_output(out, &store);
    }
    let path = match &command {
        Command::Publish { .. } | Command::Init { .. } | Command::Config { .. } => unreachable!(),
        Command::Reindex { store }
        | Command::Refs { store }
        | Command::Tag { store, .. }
        | Command::Untag { store, .. }
        | Command::Status { store }
        | Command::Versions { store }
        | Command::Retain { store, .. }
        | Command::Forget { store, .. }
        | Command::Gc { store, .. } => store,
    };
    let store = Store::open(cwd.join(path))?;
    if let Command::Gc { apply, .. } = command {
        return gc(&store, apply, out);
    }
    let _guard = store.writer_lock()?;
    let latest = if store.has_latest() {
        Some(store.latest()?)
    } else {
        None
    };
    let mut retained = store.retained()?;
    retained.sort();
    retained.dedup();
    let refs = store.named_refs()?;
    match command {
        Command::Reindex { .. } => {
            let root = store.rebuild_lookup()?;
            out.emit(json!({"lookup": root}), || {
                format!("Built selective lookup {root}.\n")
            })
        }
        Command::Refs { .. } => out.emit(json!({"refs": refs}), || {
            if refs.is_empty() {
                return "No named refs.\n".into();
            }
            refs.iter()
                .map(|r| format!("{}  {}  {}\n", r.name, r.snapshot, r.created_at))
                .collect()
        }),
        Command::Tag {
            name,
            version,
            target,
            ..
        } => {
            store.check_new_ref(&name)?;
            let target = version.or(target).unwrap_or_else(|| "latest".into());
            let id = if target == "latest" {
                store.latest()?
            } else if let Ok(id) = target.parse::<Id>() {
                id
            } else {
                store.named_ref(&target)?.snapshot
            };
            mersync_sync::gc::check_snapshot(&store, id)?;
            let value = store.create_ref(&name, id)?;
            out.emit(json!(value), || {
                format!(
                    "Created {} at {}\n  snapshot {}\n",
                    value.name, value.created_at, id
                )
            })
        }
        Command::Untag { name, apply, .. } => {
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
        Command::Status { .. } => {
            let (objects, size) = store.pack_stats()?;
            let packs = store.pack_list()?.len();
            let indexes = store.index_list()?.len();
            let pending = store.has_pending()?;
            let root = latest.map(|id| snapshot_root(&store, id)).transpose()?;
            out.emit(json!({"store": store.root, "latest": latest, "root": root,
                "config": store.config(), "retained": retained.len(), "named_refs": refs.len(), "objects": objects, "bytes": size,
                "packs": packs, "indexes": indexes, "pending": pending}), || {
                format!("Store      {}\nLatest     {}\nRoot       {}\nRetained   {} snapshots\nNamed refs {}\nObjects    {} ({}, indexed payload)\nPacks      {packs}\nIndexes    {indexes}\nPending    {}\n",
                    store.root.display(), latest.map_or("(none)".into(), |id| id.to_string()),
                    root.map_or("(none)".into(), |id| id.to_string()), retained.len(), refs.len(), objects,
                    bytes(size), if pending { "yes (cleanup blocked)" } else { "no" })
            })
        }
        Command::Versions { .. } => {
            let mut ids = retained.clone();
            ids.extend(refs.iter().map(|r| r.snapshot));
            if let Some(id) = latest {
                ids.push(id);
            }
            ids.sort();
            ids.dedup();
            ids.sort_by_key(|id| (Some(*id) != latest, *id));
            let mut rows = Vec::new();
            let mut text = String::new();
            for id in ids {
                let root = snapshot_root(&store, id)?;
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
        Command::Retain { hash, .. } => {
            snapshot_root(&store, hash)?;
            // Validate reachability before protecting a previously released version.
            mersync_sync::gc::check_snapshot(&store, hash)?;
            store.retain(hash)?;
            out.emit(json!({"snapshot": hash, "retained": true}), || {
                format!("Retained snapshot {hash}.\n")
            })
        }
        Command::Forget { hash, apply, .. } => {
            if Some(hash) == latest {
                return Err(invalid("cannot forget the latest snapshot"));
            }
            if !retained.contains(&hash) {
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
        Command::Gc { .. }
        | Command::Publish { .. }
        | Command::Init { .. }
        | Command::Config { .. } => unreachable!(),
    }
}

fn snapshot_root(store: &Store, id: Id) -> Result<Id> {
    match store.object(id)? {
        Object::Snapshot { root, .. } => Ok(root),
        _ => Err(invalid(format!("{id} is not a snapshot"))),
    }
}
