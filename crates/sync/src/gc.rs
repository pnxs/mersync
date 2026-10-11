use mersync_core::{Id, MAX_DEPTH, Object, Result, invalid};
use mersync_store::{Store, ensure_dir, unique};
use std::{fs::File, path::Path};

/// Mark everything reachable from `id`, one marker file per object so memory stays
/// bounded on large stores.
fn mark(store: &Store, id: Id, marks: &Path, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("GC reachability depth limit"));
    }
    let marker = marks.join(id.to_string());
    if marker.exists() {
        return Ok(());
    }
    File::create(marker)?;
    match store.object(id)? {
        Object::Snapshot { root, .. } => mark(store, root, marks, depth + 1)?,
        Object::Directory { entries, pages, .. } => {
            for id in entries.iter().map(|e| e.id).chain(pages) {
                mark(store, id, marks, depth + 1)?;
            }
        }
        Object::File { tree, .. } => {
            if let Some(id) = tree {
                mark(store, id, marks, depth + 1)?;
            }
        }
        Object::ChunkListNode { leaves, branches } => {
            for b in branches {
                mark(store, b.id, marks, depth + 1)?;
            }
            for c in leaves {
                if !store.contains(c.id)? {
                    return Err(invalid("retained snapshot has missing content"));
                }
                File::create(marks.join(c.id.to_string()))?;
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
/// Collect objects unreachable from retained roots and `latest` (store) or from
/// retained roots (metadata cache).
pub fn collect(store: &Store, dry_run: bool) -> Result<GcResult> {
    let _guard = store.writer_lock()?;
    if store.has_pending()? {
        return Err(invalid(
            "GC refused: unfinished snapshot download; resume sync first",
        ));
    }
    if store.is_metadata() {
        return collect_database(store, dry_run);
    }
    let marks = store
        .root
        .join("private/tmp")
        .join(format!("gc-{}", unique()));
    ensure_dir(&marks)?;
    let result = (|| {
        let mut roots = store.retained()?;
        if store.has_latest() {
            roots.push(store.latest()?);
        }
        for id in roots {
            mark(store, id, &marks, 0)?;
        }
        let (objects, bytes) =
            store.sweep_packs(|id| Ok(marks.join(id.to_string()).exists()), dry_run)?;
        Ok(GcResult {
            objects,
            bytes,
            dry_run,
        })
    })();
    std::fs::remove_dir_all(marks)?;
    result
}
/// Remove unreachable cached metadata after a sync. The caller holds the cache lock.
pub fn collect_metadata_locked(store: &Store) -> Result<GcResult> {
    if !store.is_metadata() {
        return Err(invalid("not a metadata cache"));
    }
    if store.has_pending()? {
        return Err(invalid(
            "GC refused: unfinished snapshot download; resume sync first",
        ));
    }
    collect_database(store, false)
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
