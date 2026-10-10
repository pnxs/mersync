use mersync_core::{Id, MAX_DEPTH, Object, Result, invalid};
use mersync_store::{Format, Store, bounded_read, ensure_dir, parse_ref, sync_dir, unique};
use std::{
    fs::{self, File},
    path::Path,
};

pub fn retain(store: &Store, id: Id, content: bool) -> Result<()> {
    if store.is_metadata() {
        return store.retain(id, false);
    }
    let dir = if content { "retained" } else { "import-roots" };
    mersync_store::atomic_write(
        &store.root.join("private").join(dir).join(id.to_string()),
        format!("{id}\n").as_bytes(),
    )
}
fn mark(store: &Store, id: Id, content: bool, marks: &Path, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("GC reachability depth limit"));
    }
    let mode = if content { "all" } else { "metadata" };
    let visited = marks.join(mode).join(id.to_string());
    if visited.exists() {
        return Ok(());
    }
    File::create(visited)?;
    let marker = marks.join("live").join(id.to_string());
    File::create(marker)?;
    if !content && !store.contains(id)? {
        return Ok(());
    }
    match store.object(id)? {
        Object::Snapshot { root, .. } => mark(store, root, content, marks, depth + 1)?,
        Object::Directory { entries, pages, .. } => {
            for e in entries {
                mark(store, e.id, content, marks, depth + 1)?;
            }
            for id in pages {
                mark(store, id, content, marks, depth + 1)?;
            }
        }
        Object::File { tree, .. } => {
            if let Some(id) = tree {
                mark(store, id, content, marks, depth + 1)?;
            }
        }
        Object::ChunkListNode { leaves, branches } => {
            for b in branches {
                mark(store, b.id, content, marks, depth + 1)?;
            }
            if content {
                for c in leaves {
                    if !store.contains(c.id)? {
                        return Err(invalid("retained snapshot has missing content"));
                    }
                    File::create(marks.join("live").join(c.id.to_string()))?;
                }
            }
        }
    }
    Ok(())
}
#[derive(Debug, serde::Serialize)]
pub struct GcResult {
    pub objects: u64,
    pub bytes: u64,
    pub dry_run: bool,
}
pub fn collect(store: &Store, dry_run: bool) -> Result<GcResult> {
    let _guard = store.writer_lock()?;
    collect_locked(store, dry_run, true)
}
/// Remove cached content and orphans, retaining comparison metadata.
/// The caller must hold the store's writer lock.
pub fn collect_metadata_locked(store: &Store) -> Result<GcResult> {
    if store.is_metadata() {
        return collect_database(store, false);
    }
    let retained = store.root.join("private/retained");
    if retained.exists() {
        for e in fs::read_dir(&retained)? {
            let e = e?;
            let id = parse_ref(&bounded_read(&e.path(), 65)?)?;
            store.retain(id, false)?;
            fs::remove_file(e.path())?;
        }
        sync_dir(&retained)?;
    }
    collect_locked(store, false, false)
}
fn collect_locked(store: &Store, dry_run: bool, keep_content: bool) -> Result<GcResult> {
    if store.is_metadata() {
        return collect_database(store, dry_run);
    }
    let pending = store.root.join("private/pending");
    if pending.exists() && fs::read_dir(pending)?.next().is_some() {
        return Err(invalid(
            "GC refused: unfinished snapshot download; resume sync first",
        ));
    }
    let temp = store
        .root
        .join("private/tmp")
        .join(format!("gc-{}", unique()));
    for sub in ["all", "metadata", "live"] {
        ensure_dir(&temp.join(sub))?;
    }
    let result = (|| {
        for (name, content) in [("retained", keep_content), ("import-roots", false)] {
            let dir = store.root.join("private").join(name);
            if dir.exists() {
                for e in fs::read_dir(dir)? {
                    let e = e?;
                    let id = parse_ref(&bounded_read(&e.path(), 65)?)?;
                    mark(store, id, content, &temp, 0)?;
                }
            }
        }
        if store.has_latest() {
            mark(store, store.latest()?, keep_content, &temp, 0)?;
        }
        let mut result = GcResult {
            objects: 0,
            bytes: 0,
            dry_run,
        };
        if store.format() == Format::V2 {
            let live = temp.join("live");
            let (objects, bytes) =
                store.sweep_packs(|id| Ok(live.join(id.to_string()).exists()), dry_run)?;
            result.objects = objects;
            result.bytes = bytes;
            return Ok(result);
        }
        for prefix in fs::read_dir(store.root.join("v1/objects"))? {
            let prefix = prefix?;
            if !prefix.file_type()?.is_dir() {
                return Err(invalid("unexpected objects entry"));
            }
            let p = prefix.file_name().to_string_lossy().into_owned();
            if p.len() != 2 {
                return Err(invalid("invalid object prefix"));
            }
            for e in fs::read_dir(prefix.path())? {
                let e = e?;
                let h = format!("{p}{}", e.file_name().to_string_lossy());
                let id: Id = h.parse()?;
                if !e.file_type()?.is_file() {
                    return Err(invalid("unsafe object entry"));
                }
                if !temp.join("live").join(id.to_string()).exists() {
                    result.objects += 1;
                    result.bytes = result
                        .bytes
                        .checked_add(e.metadata()?.len())
                        .ok_or_else(|| invalid("GC bytes overflow"))?;
                    if !dry_run {
                        fs::remove_file(e.path())?;
                    }
                }
            }
            if !dry_run {
                sync_dir(&prefix.path())?;
            }
        }
        Ok(result)
    })();
    fs::remove_dir_all(temp)?;
    result
}

fn mark_database(
    store: &Store,
    id: Id,
    live: &mut std::collections::BTreeSet<Id>,
    depth: usize,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("GC reachability depth limit"));
    }
    if !live.insert(id) || !store.contains(id)? {
        return Ok(());
    }
    match store.object(id)? {
        Object::Snapshot { root, .. } => mark_database(store, root, live, depth + 1)?,
        Object::Directory { entries, pages, .. } => {
            for e in entries {
                mark_database(store, e.id, live, depth + 1)?;
            }
            for id in pages {
                mark_database(store, id, live, depth + 1)?;
            }
        }
        Object::File { tree: Some(id), .. } => mark_database(store, id, live, depth + 1)?,
        Object::ChunkListNode { branches, .. } => {
            for b in branches {
                mark_database(store, b.id, live, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}
fn collect_database(store: &Store, dry_run: bool) -> Result<GcResult> {
    if !store.metadata_refs("pending")?.is_empty() {
        return Err(invalid(
            "GC refused: unfinished snapshot download; resume sync first",
        ));
    }
    let mut live = std::collections::BTreeSet::new();
    for root in store.metadata_refs("retained")? {
        mark_database(store, root, &mut live, 0)?;
    }
    let mut result = GcResult {
        objects: 0,
        bytes: 0,
        dry_run,
    };
    for (id, bytes) in store.metadata_objects()? {
        if !live.contains(&id) {
            result.objects += 1;
            result.bytes += bytes;
        }
    }
    if !dry_run && result.objects > 0 {
        store.prune_metadata(&live)?;
    }
    Ok(result)
}
