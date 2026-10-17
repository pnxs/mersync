use mersync_core::{Entry, Id, Kind, MAX_DEPTH, Metadata, Object, Params, Result, invalid};
use mersync_transport::Source;
use std::collections::{BTreeMap, VecDeque};

/// Read a snapshot and return its root directory ID and chunking parameters.
/// Fail if `id` names another object kind.
pub fn snapshot(source: &mut dyn Source, id: Id) -> Result<(Id, Params)> {
    let (root, params, _) = snapshot_details(source, id)?;
    Ok((root, params))
}
/// Read a snapshot's directory root, chunking parameters, and hardlink capability flag.
pub fn snapshot_details(source: &mut dyn Source, id: Id) -> Result<(Id, Params, bool)> {
    match source.object(id)? {
        Object::Snapshot {
            root,
            params,
            hardlinks,
        } => Ok((root, params, hardlinks)),
        _ => Err(invalid("expected Snapshot")),
    }
}
/// The fields of a File object.
pub struct FileObject {
    pub size: u64,
    pub digest: Id,
    pub tree: Option<Id>,
    pub params: Params,
    pub metadata: Metadata,
}
/// Read a File object, failing if `id` names another object kind.
pub fn file(source: &mut dyn Source, id: Id) -> Result<FileObject> {
    match source.object(id)? {
        Object::File {
            size,
            digest,
            tree,
            params,
            metadata,
        } => Ok(FileObject {
            size,
            digest,
            tree,
            params,
            metadata,
        }),
        _ => Err(invalid("expected File")),
    }
}
/// Hardlink groups seen in a tree: each anchor's file ID, smallest member path and
/// member count.
#[derive(Default)]
pub(crate) struct LinkGroups(BTreeMap<String, (Id, String, usize)>);
impl LinkGroups {
    /// Record `path` as a member of group `anchor` holding file `id`; returns whether
    /// it is the first member seen.
    pub(crate) fn add(&mut self, anchor: &str, id: Id, path: &str) -> Result<bool> {
        let Some((expected, first, count)) = self.0.get_mut(anchor) else {
            self.0.insert(anchor.to_owned(), (id, path.to_owned(), 1));
            return Ok(true);
        };
        if *expected != id {
            return Err(invalid("hardlink group has inconsistent file objects"));
        }
        if path < first.as_str() {
            *first = path.to_owned();
        }
        *count += 1;
        Ok(false)
    }
    /// Check the groups against the snapshot's hardlink flag. Each group needs at
    /// least two members and its smallest path as the anchor.
    pub(crate) fn finish(&self, advertised: bool) -> Result<()> {
        if advertised == self.0.is_empty() {
            return Err(invalid(
                "snapshot hardlink capability does not match its tree",
            ));
        }
        for (anchor, (_, first, count)) in &self.0 {
            if anchor != first || *count < 2 {
                return Err(invalid("invalid hardlink group anchor/membership"));
            }
        }
        Ok(())
    }
}
/// Children of a directory page are usually needed together; let the source batch them.
fn prefetch(source: &mut dyn Source, entries: &[Entry], pages: &[Id]) {
    let ids: Vec<Id> = entries
        .iter()
        .map(|e| e.id)
        .chain(pages.iter().copied())
        .collect();
    source.prefetch(&ids);
}
struct Frame {
    id: Id,
    entries: VecDeque<Entry>,
    pages: VecDeque<Id>,
}
pub struct Directory {
    frames: Vec<Frame>,
    last: Option<String>,
    prefetch: bool,
    pub metadata: Metadata,
}
impl Directory {
    /// Open a paged directory with child metadata prefetching enabled.
    pub fn new(source: &mut dyn Source, id: Id) -> Result<Self> {
        Self::open(source, id, true)
    }
    /// Like `new`; `prefetch` lets the source fetch the children of each page together,
    /// which only helps callers that read most of them.
    pub fn open(source: &mut dyn Source, id: Id, prefetch: bool) -> Result<Self> {
        let Object::Directory {
            metadata,
            entries,
            pages,
        } = source.object(id)?
        else {
            return Err(invalid("expected Directory"));
        };
        if prefetch {
            self::prefetch(source, &entries, &pages);
        }
        Ok(Self {
            frames: vec![Frame {
                id,
                entries: entries.into(),
                pages: pages.into(),
            }],
            last: None,
            prefetch,
            metadata,
        })
    }
    /// The page that would be entered next, if the following entries come from a page
    /// not yet opened (a page boundary).
    fn next_page(&self) -> Option<Id> {
        for frame in self.frames.iter().rev() {
            if !frame.entries.is_empty() {
                return None;
            }
            if let Some(id) = frame.pages.front() {
                return Some(*id);
            }
        }
        None
    }
    /// Skip the page returned by `next_page` without reading it.
    fn skip_page(&mut self) {
        for frame in self.frames.iter_mut().rev() {
            if frame.pages.pop_front().is_some() {
                return;
            }
        }
    }
    /// The page (or directory object) that held the entry returned last.
    pub fn page(&self) -> Option<Id> {
        self.frames.last().map(|f| f.id)
    }
    /// Skip pages that are identical in `self` and `other`; with content-defined page
    /// boundaries, unchanged runs of entries produce the same pages on both sides.
    pub fn skip_common_pages(&mut self, other: &mut Self) {
        while let (Some(a), Some(b)) = (self.next_page(), other.next_page())
            && a == b
        {
            self.skip_page();
            other.skip_page();
        }
    }
    /// Return the next directory entry, loading pages as needed, or `None` at the end.
    /// Reject duplicate or out-of-order names, page cycles, excessive depth, and page metadata.
    pub fn next(&mut self, source: &mut dyn Source) -> Result<Option<Entry>> {
        loop {
            let Some(frame) = self.frames.last_mut() else {
                return Ok(None);
            };
            if let Some(e) = frame.entries.pop_front() {
                if self.last.as_ref().is_some_and(|n| n >= &e.name) {
                    return Err(invalid("directory page order/duplicate"));
                }
                self.last = Some(e.name.clone());
                return Ok(Some(e));
            }
            if let Some(id) = frame.pages.pop_front() {
                if self.frames.len() >= MAX_DEPTH || self.frames.iter().any(|f| f.id == id) {
                    return Err(invalid("directory page cycle/depth"));
                }
                match source.object(id)? {
                    Object::Directory {
                        metadata,
                        entries,
                        pages,
                    } => {
                        if metadata != Metadata::default() {
                            return Err(invalid("page metadata must be neutral"));
                        }
                        if self.prefetch {
                            prefetch(source, &entries, &pages);
                        }
                        self.frames.push(Frame {
                            id,
                            entries: entries.into(),
                            pages: pages.into(),
                        });
                    }
                    _ => return Err(invalid("expected directory page")),
                }
            } else {
                self.frames.pop();
            }
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Operation {
    Add,
    Update,
    Delete,
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Change {
    pub operation: Operation,
    pub path: String,
    pub kind: Kind,
    pub old: Option<Id>,
    pub new: Option<Id>,
    pub size: Option<u64>,
    pub digest: Option<Id>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardlink: Option<String>,
}
/// Emit a change record, loading the new file object for its size and digest when applicable.
fn record(
    source: &mut dyn Source,
    operation: Operation,
    path: &str,
    kind: Kind,
    ids: (Option<Id>, Option<Id>),
    hardlink: Option<String>,
    emit: &mut dyn FnMut(&mut dyn Source, Change) -> Result<()>,
) -> Result<()> {
    let (old, new) = ids;
    let (size, digest) = if let (Kind::File, Some(id)) = (kind, new) {
        let f = file(source, id)?;
        (Some(f.size), Some(f.digest))
    } else {
        (None, None)
    };
    emit(
        source,
        Change {
            operation,
            path: path.into(),
            kind,
            old,
            new,
            size,
            digest,
            hardlink,
        },
    )
}
/// Emit additions or deletions for an entire subtree, visiting each parent before its children.
/// Reject traversal beyond the tree depth limit.
fn subtree(
    source: &mut dyn Source,
    e: &Entry,
    path: &str,
    add: bool,
    depth: usize,
    emit: &mut dyn FnMut(&mut dyn Source, Change) -> Result<()>,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let op = if add {
        Operation::Add
    } else {
        Operation::Delete
    };
    record(
        source,
        op,
        path,
        e.kind,
        ((!add).then_some(e.id), add.then_some(e.id)),
        if add { e.hardlink.clone() } else { None },
        emit,
    )?;
    if e.kind == Kind::Directory {
        let mut dir = Directory::new(source, e.id)?;
        while let Some(child) = dir.next(source)? {
            subtree(
                source,
                &child,
                &format!("{path}/{}", child.name),
                add,
                depth + 1,
                emit,
            )?;
        }
    }
    Ok(())
}
/// Compare directories recursively and emit metadata, content, and hardlink changes.
/// Skip identical subtrees and shared pages; report kind changes as deletion then addition.
fn compare(
    source: &mut dyn Source,
    old: Id,
    new: Id,
    prefix: &str,
    depth: usize,
    emit: &mut dyn FnMut(&mut dyn Source, Change) -> Result<()>,
) -> Result<()> {
    if old == new {
        return Ok(());
    }
    if depth > MAX_DEPTH {
        return Err(invalid("tree depth limit"));
    }
    let mut a = Directory::new(source, old)?;
    let mut b = Directory::new(source, new)?;
    if a.metadata != b.metadata {
        record(
            source,
            Operation::Update,
            prefix,
            Kind::Directory,
            (Some(old), Some(new)),
            None,
            emit,
        )?;
    }
    a.skip_common_pages(&mut b);
    let mut x = a.next(source)?;
    let mut y = b.next(source)?;
    while x.is_some() || y.is_some() {
        let ordering = match (&x, &y) {
            (Some(x), Some(y)) => x.name.cmp(&y.name),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            _ => unreachable!(),
        };
        match ordering {
            std::cmp::Ordering::Less => {
                let e = x.take().unwrap();
                let p = join(prefix, &e.name);
                subtree(source, &e, &p, false, depth + 1, emit)?;
                x = a.next(source)?;
            }
            std::cmp::Ordering::Greater => {
                let e = y.take().unwrap();
                let p = join(prefix, &e.name);
                subtree(source, &e, &p, true, depth + 1, emit)?;
                y = b.next(source)?;
            }
            std::cmp::Ordering::Equal => {
                let left = x.take().unwrap();
                let right = y.take().unwrap();
                let p = join(prefix, &left.name);
                if left.kind != right.kind {
                    subtree(source, &left, &p, false, depth + 1, emit)?;
                    subtree(source, &right, &p, true, depth + 1, emit)?;
                } else if left.id != right.id || left.hardlink != right.hardlink {
                    if left.kind == Kind::Directory {
                        compare(source, left.id, right.id, &p, depth + 1, emit)?;
                    } else {
                        record(
                            source,
                            Operation::Update,
                            &p,
                            Kind::File,
                            (Some(left.id), Some(right.id)),
                            right.hardlink.clone(),
                            emit,
                        )?;
                    }
                }
                a.skip_common_pages(&mut b);
                x = a.next(source)?;
                y = b.next(source)?;
            }
        }
    }
    Ok(())
}
/// Join a tree-relative prefix and entry name with a slash, allowing an empty prefix.
fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.into()
    } else {
        format!("{prefix}/{name}")
    }
}
/// Emit changes between two snapshots without fetching file contents.
/// Skip equal subtrees and pages, and propagate source or callback errors.
pub fn diff(
    source: &mut dyn Source,
    old: Id,
    new: Id,
    mut emit: impl FnMut(Change) -> Result<()>,
) -> Result<()> {
    diff_with_source(source, old, new, |_, change| emit(change))
}

/// Like `diff`, but lend the source to each callback for streaming chunk details.
/// This avoids buffering all changes or opening a second remote connection pool.
pub fn diff_with_source(
    source: &mut dyn Source,
    old: Id,
    new: Id,
    mut emit: impl FnMut(&mut dyn Source, Change) -> Result<()>,
) -> Result<()> {
    let (a, _) = snapshot(source, old)?;
    let (b, _, hardlinks) = snapshot_details(source, new)?;
    compare(source, a, b, "", 0, &mut |source, c| {
        if c.hardlink.is_some() && !hardlinks {
            return Err(invalid("snapshot does not advertise its hardlink entries"));
        }
        emit(source, c)
    })
}

/// Version of the JSON change report. File records carry an optional `hardlink`
/// anchor; absence means the file is independent.
pub const REPORT_VERSION: u64 = 1;

/// Chunk occurrences in the target file, compared with content available in its
/// previous version. A repeated or moved chunk can reuse any matching old chunk.
#[derive(Debug, Default, serde::Serialize)]
pub struct ChunkDiff {
    pub old_total: u64,
    pub total: u64,
    pub different: u64,
    pub reused: u64,
    pub old_bytes: u64,
    pub total_bytes: u64,
    pub different_bytes: u64,
    pub reused_bytes: u64,
}

impl ChunkDiff {
    /// Add `other` to these totals.
    pub fn add(&mut self, other: &Self) -> Result<()> {
        for (total, value) in [
            (&mut self.old_total, other.old_total),
            (&mut self.total, other.total),
            (&mut self.different, other.different),
            (&mut self.reused, other.reused),
            (&mut self.old_bytes, other.old_bytes),
            (&mut self.total_bytes, other.total_bytes),
            (&mut self.different_bytes, other.different_bytes),
            (&mut self.reused_bytes, other.reused_bytes),
        ] {
            *total = total
                .checked_add(value)
                .ok_or_else(|| invalid("chunk summary overflow"))?;
        }
        Ok(())
    }
}

/// Compare file chunk references without reading payloads. `None` represents an
/// added/deleted side. Validate chunk-tree totals against the file's size.
pub fn chunk_diff(source: &mut dyn Source, old: Option<Id>, new: Option<Id>) -> Result<ChunkDiff> {
    fn visit(
        source: &mut dyn Source,
        file: Option<Id>,
        mut emit: impl FnMut(Id, u64) -> Result<()>,
    ) -> Result<(u64, u64)> {
        let Some(id) = file else { return Ok((0, 0)) };
        let FileObject { size, tree, .. } = self::file(source, id)?;
        let (bytes, count) = match tree {
            Some(tree) => chunks(source, tree, |_, id, length| emit(id, length))?,
            None => (0, 0),
        };
        if bytes != size {
            return Err(invalid("file chunk totals mismatch"));
        }
        Ok((bytes, count))
    }
    let mut available = std::collections::BTreeSet::new();
    let (old_bytes, old_total) = visit(source, old, |id, length| {
        available.insert((id, length));
        Ok(())
    })?;
    let mut reused = 0;
    let mut reused_bytes = 0u64;
    let (total_bytes, total) = visit(source, new, |id, length| {
        if available.contains(&(id, length)) {
            reused += 1;
            reused_bytes = reused_bytes
                .checked_add(length)
                .ok_or_else(|| invalid("chunk sum overflow"))?;
        }
        Ok(())
    })?;
    Ok(ChunkDiff {
        old_total,
        total,
        different: total - reused,
        reused,
        old_bytes,
        total_bytes,
        different_bytes: total_bytes - reused_bytes,
        reused_bytes,
    })
}

/// Validate groups in a snapshot that advertises hardlinks.
/// Require a shared file ID, at least two members, and the smallest path as each anchor.
/// Return immediately when the snapshot does not advertise hardlinks.
pub fn validate_hardlink_groups(source: &mut dyn Source, target: Id) -> Result<()> {
    /// Gather hardlink groups while walking directories, rejecting excessive depth.
    fn walk(
        source: &mut dyn Source,
        id: Id,
        prefix: &str,
        depth: usize,
        groups: &mut LinkGroups,
    ) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(invalid("tree depth limit"));
        }
        let mut d = Directory::new(source, id)?;
        while let Some(e) = d.next(source)? {
            let path = join(prefix, &e.name);
            if e.kind == Kind::Directory {
                walk(source, e.id, &path, depth + 1, groups)?;
            } else if let Some(anchor) = &e.hardlink {
                groups.add(anchor, e.id, &path)?;
            }
        }
        Ok(())
    }
    let (root, _, hardlinks) = snapshot_details(source, target)?;
    if !hardlinks {
        return Ok(());
    }
    let mut groups = LinkGroups::default();
    walk(source, root, "", 0, &mut groups)?;
    groups.finish(true)
}

/// Visit chunk references in file order, returning total bytes and chunk count.
/// Validate branch totals, depth, cycles, and arithmetic overflow; the callback reads content.
pub fn chunks(
    source: &mut dyn Source,
    id: Id,
    mut emit: impl FnMut(&mut dyn Source, Id, u64) -> Result<()>,
) -> Result<(u64, u64)> {
    /// Walk a chunk subtree in order, checking ancestry and advertised child totals.
    /// Return its byte and chunk totals, propagating callback failures.
    fn visit(
        source: &mut dyn Source,
        id: Id,
        depth: usize,
        ancestry: &mut Vec<Id>,
        emit: &mut dyn FnMut(&mut dyn Source, Id, u64) -> Result<()>,
    ) -> Result<(u64, u64)> {
        if depth > MAX_DEPTH || ancestry.contains(&id) {
            return Err(invalid("chunk tree cycle/depth"));
        }
        ancestry.push(id);
        let mut total = 0u64;
        let mut count = 0u64;
        match source.object(id)? {
            Object::ChunkListNode { leaves, branches } => {
                source.prefetch(&branches.iter().map(|b| b.id).collect::<Vec<_>>());
                for c in leaves {
                    emit(source, c.id, c.length)?;
                    total = total
                        .checked_add(c.length)
                        .ok_or_else(|| invalid("chunk sum overflow"))?;
                    count = count
                        .checked_add(1)
                        .ok_or_else(|| invalid("chunk count overflow"))?;
                }
                for b in branches {
                    let (bytes, chunks) = visit(source, b.id, depth + 1, ancestry, emit)?;
                    if bytes != b.bytes || chunks != b.chunks {
                        return Err(invalid("chunk subtree totals mismatch"));
                    }
                    total = total
                        .checked_add(bytes)
                        .ok_or_else(|| invalid("chunk sum overflow"))?;
                    count = count
                        .checked_add(chunks)
                        .ok_or_else(|| invalid("chunk count overflow"))?;
                }
            }
            _ => return Err(invalid("expected chunk tree node")),
        };
        ancestry.pop();
        Ok((total, count))
    }
    visit(source, id, 0, &mut vec![], &mut emit)
}
