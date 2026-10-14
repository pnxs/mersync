use super::elapsed;
use super::{
    Id, Object, OrInvalid, Output, Path, PathBuf, Result, Store, bytes, invalid, json, plural,
};
use clap::{Subcommand, ValueEnum};
use mersync_core::Params;
use mersync_store::Verify;
use std::time::Instant;

#[derive(Clone, Copy, ValueEnum)]
pub enum VerifyExisting {
    /// Read existing objects back and compare their bytes before reuse.
    Full,
    /// Reuse existing objects whose stored length matches, without reading them.
    Fast,
}

#[derive(Subcommand)]
pub enum Command {
    /// Publish a quiesced source directory into a store.
    Publish {
        source: PathBuf,
        store: PathBuf,
        /// Create a named version with a UTC creation timestamp.
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value_t = 16384)]
        min_chunk: u64,
        #[arg(long, default_value_t = 262144)]
        max_chunk: u64,
        #[arg(long, default_value_t = 16)]
        mask_bits: u64,
        /// Preserve modification times.
        #[arg(long)]
        timestamps: bool,
        /// Keep separate directory nodes only down to this depth (the root is 0); a
        /// directory at this depth lists its whole subtree, so deep trees need fewer
        /// objects and lookups.
        #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
        max_depth: Option<u64>,
        /// How objects already in the store are checked before reuse.
        #[arg(long, value_enum, default_value = "full")]
        verify_existing: VerifyExisting,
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
        min_chunk,
        max_chunk,
        mask_bits,
        timestamps,
        max_depth,
        verify_existing,
    } = command
    {
        let (source, store_path) = (here(source), here(store));
        let store = Store::new(&store_path)?.with_verify(match verify_existing {
            VerifyExisting::Full => Verify::Full,
            VerifyExisting::Fast => Verify::Fast,
        });
        let id = mersync_publisher::publish_named(
            &source,
            &store,
            mersync_publisher::Options {
                params: Params {
                    version: 1,
                    min: min_chunk,
                    max: max_chunk,
                    mask_bits,
                },
                timestamps,
                max_depth: max_depth.map(|d| d as usize),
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
    let path = match &command {
        Command::Publish { .. } => unreachable!(),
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
                "retained": retained.len(), "named_refs": refs.len(), "objects": objects, "bytes": size,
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
        Command::Gc { .. } | Command::Publish { .. } => unreachable!(),
    }
}

fn snapshot_root(store: &Store, id: Id) -> Result<Id> {
    match store.object(id)? {
        Object::Snapshot { root, .. } => Ok(root),
        _ => Err(invalid(format!("{id} is not a snapshot"))),
    }
}
