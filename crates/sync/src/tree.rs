use mersync_core::{Entry, Id, Kind, MAX_DEPTH, Metadata, Object, Params, Result, invalid};
use mersync_transport::Source;
use std::collections::VecDeque;

pub fn snapshot(source: &mut dyn Source, id: Id) -> Result<(Id, Params)> {
    match source.object(id)? {
        Object::Snapshot { root, params } => Ok((root, params)),
        _ => Err(invalid("expected Snapshot")),
    }
}
struct Frame {
    id: Id,
    entries: VecDeque<Entry>,
    pages: VecDeque<Id>,
}
pub struct Directory {
    frames: Vec<Frame>,
    last: Option<String>,
    pub metadata: Metadata,
}
impl Directory {
    pub fn new(source: &mut dyn Source, id: Id) -> Result<Self> {
        let mut frames = vec![];
        let metadata = match source.object(id)? {
            Object::Directory {
                metadata,
                entries,
                pages,
            } => {
                frames.push(Frame {
                    id,
                    entries: entries.into(),
                    pages: pages.into(),
                });
                metadata
            }
            _ => return Err(invalid("expected Directory")),
        };
        Ok(Self {
            frames: std::mem::take(&mut frames),
            last: None,
            metadata,
        })
    }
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
}
fn record(
    source: &mut dyn Source,
    operation: Operation,
    path: &str,
    kind: Kind,
    old: Option<Id>,
    new: Option<Id>,
    emit: &mut dyn FnMut(Change) -> Result<()>,
) -> Result<()> {
    let (size, digest) = if let (Kind::File, Some(id)) = (kind, new) {
        match source.object(id)? {
            Object::File { size, digest, .. } => (Some(size), Some(digest)),
            _ => return Err(invalid("expected File")),
        }
    } else {
        (None, None)
    };
    emit(Change {
        operation,
        path: path.into(),
        kind,
        old,
        new,
        size,
        digest,
    })
}
fn subtree(
    source: &mut dyn Source,
    e: &Entry,
    path: &str,
    add: bool,
    depth: usize,
    emit: &mut dyn FnMut(Change) -> Result<()>,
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
        (!add).then_some(e.id),
        add.then_some(e.id),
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
fn compare(
    source: &mut dyn Source,
    old: Id,
    new: Id,
    prefix: &str,
    depth: usize,
    emit: &mut dyn FnMut(Change) -> Result<()>,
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
            Some(old),
            Some(new),
            emit,
        )?;
    }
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
                } else if left.id != right.id {
                    if left.kind == Kind::Directory {
                        compare(source, left.id, right.id, &p, depth + 1, emit)?;
                    } else {
                        record(
                            source,
                            Operation::Update,
                            &p,
                            Kind::File,
                            Some(left.id),
                            Some(right.id),
                            emit,
                        )?;
                    }
                }
                x = a.next(source)?;
                y = b.next(source)?;
            }
        }
    }
    Ok(())
}
fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.into()
    } else {
        format!("{prefix}/{name}")
    }
}
pub fn diff(
    source: &mut dyn Source,
    old: Id,
    new: Id,
    mut emit: impl FnMut(Change) -> Result<()>,
) -> Result<()> {
    let (a, _) = snapshot(source, old)?;
    let (b, _) = snapshot(source, new)?;
    compare(source, a, b, "", 0, &mut emit)
}

pub fn chunks(
    source: &mut dyn Source,
    id: Id,
    mut emit: impl FnMut(&mut dyn Source, Id, u64) -> Result<()>,
) -> Result<(u64, u64)> {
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
