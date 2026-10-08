use mersync_core::{
    Branch, Chunk, Entry, FANOUT, Id, Kind, MAX_DEPTH, Metadata, Object, Params, Result, invalid,
};
use mersync_store::{Store, lock, unique};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub fn selected(m: &fs::Metadata, timestamps: bool, file: bool) -> Metadata {
    Metadata {
        executable: if file { m.mode() & 0o111 } else { 0 },
        mtime: timestamps.then_some((m.mtime(), m.mtime_nsec() as u32)),
    }
}
fn unchanged(a: &fs::Metadata, b: &fs::Metadata) -> bool {
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}

struct ChunkTree<'a> {
    store: &'a Store,
    leaves: Vec<Chunk>,
    levels: Vec<Vec<Branch>>,
}
impl<'a> ChunkTree<'a> {
    fn new(store: &'a Store) -> Self {
        Self {
            store,
            leaves: vec![],
            levels: vec![],
        }
    }
    fn branch(&self, children: Vec<Branch>) -> Result<Branch> {
        let bytes = children.iter().try_fold(0u64, |a, b| {
            a.checked_add(b.bytes)
                .ok_or_else(|| invalid("chunk bytes overflow"))
        })?;
        let chunks = children.iter().try_fold(0u64, |a, b| {
            a.checked_add(b.chunks)
                .ok_or_else(|| invalid("chunk count overflow"))
        })?;
        Ok(Branch {
            id: self.store.put_object(&Object::ChunkListNode {
                leaves: vec![],
                branches: children,
            })?,
            bytes,
            chunks,
        })
    }
    fn push(&mut self, b: Branch, level: usize) -> Result<()> {
        if self.levels.len() <= level {
            self.levels.push(vec![]);
        }
        self.levels[level].push(b);
        if self.levels[level].len() == FANOUT {
            let children = std::mem::take(&mut self.levels[level]);
            let b = self.branch(children)?;
            self.push(b, level + 1)?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.leaves.is_empty() {
            return Ok(());
        }
        let leaves = std::mem::take(&mut self.leaves);
        let bytes = leaves.iter().map(|c| c.length).sum();
        let chunks = leaves.len() as u64;
        let id = self.store.put_object(&Object::ChunkListNode {
            leaves,
            branches: vec![],
        })?;
        self.push(Branch { id, bytes, chunks }, 0)
    }
    fn add(&mut self, c: Chunk) -> Result<()> {
        self.leaves.push(c);
        if self.leaves.len() == FANOUT {
            self.flush()?;
        }
        Ok(())
    }
    fn finish(mut self) -> Result<Option<Id>> {
        self.flush()?;
        let mut i = 0;
        while i < self.levels.len() {
            let children = std::mem::take(&mut self.levels[i]);
            if children.is_empty() {
                i += 1;
                continue;
            }
            if i + 1 == self.levels.len() {
                if children.len() == 1 {
                    return Ok(Some(children[0].id));
                }
                return Ok(Some(self.branch(children)?.id));
            }
            let b = self.branch(children)?;
            self.push(b, i + 1)?;
            i += 1;
        }
        Ok(None)
    }
}
fn publish_file(path: &Path, store: &Store, params: Params, timestamps: bool) -> Result<Id> {
    let before = fs::symlink_metadata(path)?;
    if !before.is_file() {
        return Err(invalid("source file type changed"));
    }
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(0x20000)
        .open(path)?;
    if !unchanged(&before, &f.metadata()?) {
        return Err(invalid("source file replaced before read"));
    }
    let mut h = mersync_core::file_hasher();
    let mut size = 0u64;
    let mut tree = ChunkTree::new(store);
    mersync_chunker::split(&mut f, params, |bytes| {
        h.update(bytes);
        size = size
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("file size overflow"))?;
        let id = store.put_data(bytes)?;
        tree.add(Chunk {
            id,
            length: bytes.len() as u64,
        })
    })?;
    if size != before.len()
        || !unchanged(&before, &f.metadata()?)
        || !unchanged(&before, &fs::symlink_metadata(path)?)
    {
        return Err(invalid(format!("source changed: {}", path.display())));
    }
    store.put_object(&Object::File {
        size,
        digest: Id(*h.finalize().as_bytes()),
        tree: tree.finish()?,
        params,
        metadata: selected(&before, timestamps, true),
    })
}

fn read_entry(reader: &mut BufReader<File>) -> Result<Option<Entry>> {
    let mut s = String::new();
    let n = reader.read_line(&mut s)?;
    if n == 0 {
        return Ok(None);
    }
    if s.len() > 65536 {
        return Err(invalid("sort record limit"));
    }
    Ok(Some(
        serde_json::from_str(&s).map_err(|e| invalid(e.to_string()))?,
    ))
}
fn write_entry(writer: &mut impl Write, e: &Entry) -> Result<()> {
    serde_json::to_writer(&mut *writer, e).map_err(|e| invalid(e.to_string()))?;
    writer.write_all(b"\n")?;
    Ok(())
}
fn merge(runs: &[PathBuf], out: &Path) -> Result<()> {
    let mut readers = runs
        .iter()
        .map(|p| File::open(p).map(BufReader::new))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut heap = BTreeMap::new();
    for (i, r) in readers.iter_mut().enumerate() {
        if let Some(e) = read_entry(r)? {
            heap.insert((e.name.clone(), i), e);
        }
    }
    let mut w = BufWriter::new(File::create(out)?);
    while let Some(((name, i), e)) = heap.pop_first() {
        write_entry(&mut w, &e)?;
        if let Some(e) = read_entry(&mut readers[i])? {
            if e.name <= name {
                return Err(invalid("sort order/duplicate"));
            }
            heap.insert((e.name.clone(), i), e);
        }
    }
    w.flush()?;
    Ok(())
}
struct Entries<'a> {
    store: &'a Store,
    entries: Vec<Entry>,
    levels: Vec<Vec<Id>>,
}
impl<'a> Entries<'a> {
    fn page(&self, entries: Vec<Entry>, pages: Vec<Id>) -> Result<Id> {
        self.store.put_object(&Object::Directory {
            metadata: Metadata::default(),
            entries,
            pages,
        })
    }
    fn push(&mut self, id: Id, level: usize) -> Result<()> {
        if self.levels.len() <= level {
            self.levels.push(vec![]);
        }
        self.levels[level].push(id);
        if self.levels[level].len() == FANOUT {
            let pages = std::mem::take(&mut self.levels[level]);
            let id = self.page(vec![], pages)?;
            self.push(id, level + 1)?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if !self.entries.is_empty() {
            let entries = std::mem::take(&mut self.entries);
            let id = self.page(entries, vec![])?;
            self.push(id, 0)?;
        }
        Ok(())
    }
    fn add(&mut self, e: Entry) -> Result<()> {
        self.entries.push(e);
        if self.entries.len() == FANOUT {
            self.flush()?;
        }
        Ok(())
    }
    fn finish(mut self, metadata: Metadata) -> Result<Id> {
        self.flush()?;
        let mut i = 0;
        while i < self.levels.len() {
            let pages = std::mem::take(&mut self.levels[i]);
            if pages.is_empty() {
                i += 1;
                continue;
            }
            if i + 1 == self.levels.len() {
                return self.store.put_object(&Object::Directory {
                    metadata,
                    entries: vec![],
                    pages,
                });
            }
            let id = self.page(vec![], pages)?;
            self.push(id, i + 1)?;
            i += 1;
        }
        self.store.put_object(&Object::Directory {
            metadata,
            entries: vec![],
            pages: vec![],
        })
    }
}
fn publish_dir(
    path: &Path,
    store: &Store,
    params: Params,
    timestamps: bool,
    depth: usize,
) -> Result<Id> {
    if depth > MAX_DEPTH {
        return Err(invalid("source depth limit"));
    }
    let before = fs::symlink_metadata(path)?;
    if !before.is_dir() {
        return Err(invalid("source directory type changed"));
    }
    let temp = store.root.join("private/tmp").join(unique());
    fs::create_dir(&temp)?;
    let result = (|| {
        let mut runs = vec![];
        let mut buffer = vec![];
        let flush = |buffer: &mut Vec<Entry>, runs: &mut Vec<PathBuf>| -> Result<()> {
            buffer.sort_by(|a, b| a.name.cmp(&b.name));
            let p = temp.join(unique());
            let mut w = BufWriter::new(File::create(&p)?);
            for e in buffer.drain(..) {
                write_entry(&mut w, &e)?;
            }
            w.flush()?;
            runs.push(p);
            Ok(())
        };
        for e in fs::read_dir(path)? {
            let e = e?;
            let name = e
                .file_name()
                .to_str()
                .ok_or_else(|| invalid("non-UTF-8 name"))?
                .to_owned();
            mersync_core::name_valid(&name)?;
            let typ = e.file_type()?;
            let (kind, id) = if typ.is_dir() {
                (
                    Kind::Directory,
                    publish_dir(&e.path(), store, params, timestamps, depth + 1)?,
                )
            } else if typ.is_file() {
                (
                    Kind::File,
                    publish_file(&e.path(), store, params, timestamps)?,
                )
            } else {
                return Err(invalid("symlink/special source file unsupported"));
            };
            buffer.push(Entry { name, kind, id });
            if buffer.len() == 4096 {
                flush(&mut buffer, &mut runs)?;
            }
        }
        if !buffer.is_empty() {
            flush(&mut buffer, &mut runs)?;
        }
        while runs.len() > 64 {
            let mut next = vec![];
            for group in runs.chunks(64) {
                let out = temp.join(unique());
                merge(group, &out)?;
                next.push(out);
                for p in group {
                    fs::remove_file(p)?;
                }
            }
            runs = next;
        }
        let mut tree = Entries {
            store,
            entries: vec![],
            levels: vec![],
        };
        if !runs.is_empty() {
            let sorted = temp.join("sorted");
            merge(&runs, &sorted)?;
            let mut reader = BufReader::new(File::open(sorted)?);
            while let Some(e) = read_entry(&mut reader)? {
                tree.add(e)?;
            }
        }
        if !unchanged(&before, &fs::symlink_metadata(path)?) {
            return Err(invalid("source directory changed"));
        }
        tree.finish(selected(&before, timestamps, false))
    })();
    let cleanup = fs::remove_dir_all(temp);
    let id = result?;
    cleanup?;
    Ok(id)
}
pub fn publish(source: &Path, store: &Store, params: Params, timestamps: bool) -> Result<Id> {
    params.validate()?;
    let source = source.canonicalize()?;
    let root = store.root.canonicalize()?;
    if source.starts_with(&root) || root.starts_with(&source) {
        return Err(invalid("source and store must not overlap"));
    }
    let _guard = lock(&store.root.join("private"))?;
    let root = publish_dir(&source, store, params, timestamps, 0)?;
    let id = store.put_object(&Object::Snapshot { root, params })?;
    store.publish_ref(id)?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deterministic_pages_and_empty_files() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir(&src).unwrap();
        fs::create_dir(src.join("empty")).unwrap();
        for i in 0..270 {
            fs::write(
                src.join(format!("{i:04}")),
                if i == 0 {
                    b"".as_slice()
                } else {
                    b"same".as_slice()
                },
            )
            .unwrap();
        }
        let s = Store::new(t.path().join("store")).unwrap();
        let a = publish(&src, &s, Params::default(), false).unwrap();
        let b = publish(&src, &s, Params::default(), false).unwrap();
        assert_eq!(a, b);
        assert_eq!(s.latest().unwrap(), a);
    }
    #[test]
    fn overlap_and_symlink_rejected() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::new(t.path().join("store")).unwrap();
        assert!(publish(t.path(), &s, Params::default(), false).is_err());
        let src = t.path().join("source");
        fs::create_dir(&src).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", src.join("link")).unwrap();
        assert!(publish(&src, &s, Params::default(), false).is_err());
    }
}
