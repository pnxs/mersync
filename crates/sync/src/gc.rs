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
    let object = store.object(id)?;
    if let Object::ChunkListNode { leaves, .. } = &object {
        for c in leaves {
            if !store.contains(c.id)? {
                return Err(invalid("retained snapshot has missing content"));
            }
            File::create(marks.join(c.id.to_string()))?;
        }
    }
    for child in object.children() {
        mark(store, child, marks, depth + 1)?;
    }
    Ok(())
}
#[derive(Debug, serde::Serialize)]
pub struct GcResult {
    pub objects: u64,
    pub bytes: u64,
    pub dry_run: bool,
}
/// Check that snapshot metadata is valid and all referenced content exists.
/// The caller holds the writer lock. Chunk payload digests are not checked.
pub fn check_snapshot(store: &Store, id: Id) -> Result<()> {
    if !matches!(store.object(id)?, Object::Snapshot { .. }) {
        return Err(invalid("expected Snapshot"));
    }
    let marks = store
        .root
        .join("private/tmp")
        .join(format!("check-{}", unique()));
    ensure_dir(&marks)?;
    let result = mark(store, id, &marks, 0);
    std::fs::remove_dir_all(marks)?;
    result
}
/// Collect objects unreachable from retained roots and `latest` (store) or from
/// retained roots (metadata cache).
/// Acquire the writer lock and refuse collection while downloads are pending.
/// With `dry_run`, report unreachable object and byte counts without deleting them.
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
        roots.extend(store.named_refs()?.into_iter().map(|r| r.snapshot));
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
/// Skip collection below the minimum cache size or until the object count has doubled
/// since the last collection. Reject pending downloads and non-cache backends.
pub fn collect_metadata_locked(store: &Store) -> Result<GcResult> {
    if !store.is_metadata() {
        return Err(invalid("not a metadata cache"));
    }
    if store.has_pending()? {
        return Err(invalid(
            "GC refused: unfinished snapshot download; resume sync first",
        ));
    }
    // Collecting walks every kept object, so it only runs once the cache has doubled
    // since the last collection; freed pages are reused without vacuuming.
    let count = store.object_count()?;
    let last = store.setting(AFTER_GC)?.unwrap_or(0);
    if count < (2 * last).max(MIN_OBJECTS) {
        tracing::debug!("cache cleanup skipped: {count} objects, {last} after the last one");
        return Ok(GcResult {
            objects: 0,
            bytes: 0,
            dry_run: false,
        });
    }
    let result = collect_database(store, false)?;
    store.set_setting(AFTER_GC, count - result.objects)?;
    tracing::debug!(
        "cache cleanup removed {} of {count} objects",
        result.objects
    );
    Ok(result)
}
const AFTER_GC: &str = "objects_after_gc";
/// Caches smaller than this are never worth a collection pass.
const MIN_OBJECTS: u64 = 1024;

/// Mark cached metadata reachable from `id`, enforcing the traversal depth limit.
/// Stop at missing objects and file objects; chunk lists are not retained between syncs.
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
    let object = store.object(id)?;
    // Chunk lists are only needed during a sync; changed files are re-chunked locally.
    if matches!(object, Object::File { .. }) {
        return Ok(());
    }
    for child in object.children() {
        mark_database(store, child, live, depth + 1)?;
    }
    Ok(())
}
/// Count metadata unreachable from retained cache roots and delete it unless `dry_run`.
/// The caller must hold the cache writer lock and exclude pending downloads.
fn collect_database(store: &Store, dry_run: bool) -> Result<GcResult> {
    let mut live = std::collections::BTreeSet::new();
    for root in store.retained()? {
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
