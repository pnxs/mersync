use mersync_core::{
    Branch, Chunk, Entry, FANOUT, Id, Kind, MAX_DEPTH, Metadata, Object, Params, Result, invalid,
};
use mersync_store::{Store, unique};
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
        && a.nlink() == b.nlink()
}

struct LinkGroup {
    anchor: String,
    members: usize,
    metadata: fs::Metadata,
    file: Option<Id>,
}
/// Source hardlink groups. Publication first runs a discovery pass that records
/// groups while publishing; anchors are only final once the whole tree is seen. Only
/// if a group has several members in the tree is a resolved pass needed, and it only
/// revisits directories that contain group members.
struct Hardlinks {
    root: PathBuf,
    resolved: bool,
    groups: BTreeMap<(u64, u64), LinkGroup>,
    /// Discovery: members seen. Resolved pass: members not yet revisited.
    remaining: BTreeMap<PathBuf, (u64, u64)>,
    /// Link-free subdirectories of directories that the resolved pass revisits.
    reuse: BTreeMap<PathBuf, (fs::Metadata, Id)>,
}
impl Hardlinks {
    fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
            resolved: false,
            groups: BTreeMap::new(),
            remaining: BTreeMap::new(),
            reuse: BTreeMap::new(),
        }
    }
    /// Whether discovery found a group needing anchors; switches to the resolved pass.
    fn resolve(&mut self) -> bool {
        self.resolved = true;
        self.groups.values().any(|g| g.members > 1)
    }
    fn file(&mut self, path: &Path, metadata: &fs::Metadata) -> Result<Option<&mut LinkGroup>> {
        if !self.resolved {
            if metadata.nlink() <= 1 {
                return Ok(None);
            }
            let relative = path
                .strip_prefix(&self.root)
                .unwrap()
                .to_str()
                .ok_or_else(|| invalid("non-UTF-8 name"))?
                .to_owned();
            let key = (metadata.dev(), metadata.ino());
            let group = self.groups.entry(key).or_insert_with(|| LinkGroup {
                anchor: relative.clone(),
                members: 0,
                metadata: metadata.clone(),
                file: None,
            });
            if !unchanged(&group.metadata, metadata) {
                return Err(invalid("source hardlinks changed"));
            }
            group.members += 1;
            if relative < group.anchor {
                group.anchor = relative;
            }
            self.remaining.insert(path.to_owned(), key);
            return Ok(Some(group));
        }
        if let Some(key) = self.remaining.remove(path) {
            let group = self.groups.get_mut(&key).unwrap();
            if key != (metadata.dev(), metadata.ino()) || !unchanged(&group.metadata, metadata) {
                return Err(invalid("source hardlinks changed"));
            }
            Ok(Some(group))
        } else if metadata.nlink() > 1 {
            Err(invalid("source hardlinks changed"))
        } else {
            Ok(None)
        }
    }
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
fn publish_file(
    path: &Path,
    store: &Store,
    params: Params,
    timestamps: bool,
    links: &mut Hardlinks,
) -> Result<(Id, Option<String>, bool)> {
    let before = fs::symlink_metadata(path)?;
    if !before.is_file() {
        return Err(invalid("source file type changed"));
    }
    let resolved = links.resolved;
    let group = links.file(path, &before)?;
    let hardlink = group
        .as_ref()
        .filter(|g| resolved && g.members > 1)
        .map(|g| g.anchor.clone());
    let multiple = group.is_some();
    if let Some(id) = group.as_ref().and_then(|g| g.file) {
        return Ok((id, hardlink, multiple));
    }
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(0x20000)
        .open(path)?;
    if !unchanged(&before, &f.metadata()?) {
        return Err(invalid("source file replaced before read"));
    }
    let mut size = 0u64;
    let mut tree = ChunkTree::new(store);
    let mut chunk = |bytes: &[u8]| {
        size = size
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("file size overflow"))?;
        let id = store.put_data(bytes)?;
        tree.add(Chunk {
            id,
            length: bytes.len() as u64,
        })
    };
    let digest = if before.len() < PARALLEL_DIGEST {
        let mut h = mersync_core::file_hasher();
        mersync_chunker::split(&mut f, params, |bytes| {
            h.update(bytes);
            chunk(bytes)
        })?;
        h.finalize()
    } else {
        // Large files: the whole-file digest runs beside chunk hashing and storage.
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(8);
            let worker = scope.spawn(move || {
                let mut h = mersync_core::file_hasher();
                for bytes in rx {
                    h.update(&bytes);
                }
                h.finalize()
            });
            let result = mersync_chunker::split(&mut f, params, |bytes| {
                tx.send(bytes.to_vec())
                    .map_err(|_| invalid("file digest worker stopped"))?;
                chunk(bytes)
            });
            drop(tx);
            let digest = worker
                .join()
                .map_err(|_| invalid("file digest worker panicked"))?;
            result.map(|_| digest)
        })?
    };
    if size != before.len()
        || !unchanged(&before, &f.metadata()?)
        || !unchanged(&before, &fs::symlink_metadata(path)?)
    {
        return Err(invalid(format!("source changed: {}", path.display())));
    }
    let id = store.put_object(&Object::File {
        size,
        digest: Id(*digest.as_bytes()),
        tree: tree.finish()?,
        params,
        metadata: selected(&before, timestamps, true),
    })?;
    if let Some(group) = group {
        group.file = Some(id);
    }
    Ok((id, hardlink, multiple))
}

/// Files at least this large compute their whole-file digest on a separate thread.
const PARALLEL_DIGEST: u64 = 4 << 20;
/// Directories with fewer entries are sorted in memory without spill files.
const SORT_RUN: usize = 4096;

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
struct Published {
    id: Id,
    /// The subtree contains a file with several links.
    linked: bool,
    metadata: fs::Metadata,
}
fn publish_dir(
    path: &Path,
    store: &Store,
    params: Params,
    timestamps: bool,
    depth: usize,
    links: &mut Hardlinks,
) -> Result<Published> {
    if depth > MAX_DEPTH {
        return Err(invalid("source depth limit"));
    }
    let before = fs::symlink_metadata(path)?;
    if !before.is_dir() {
        return Err(invalid("source directory type changed"));
    }
    // Spill files are only needed for directories larger than one sort run.
    let mut temp: Option<PathBuf> = None;
    let result = (|| {
        let mut runs = vec![];
        let mut buffer = vec![];
        let mut linked = false;
        let mut link_free = vec![];
        let mut flush = |buffer: &mut Vec<Entry>, runs: &mut Vec<PathBuf>| -> Result<()> {
            buffer.sort_by(|a, b| a.name.cmp(&b.name));
            let dir = match &temp {
                Some(dir) => dir.clone(),
                None => {
                    let dir = store.root.join("private/tmp").join(unique());
                    fs::create_dir(&dir)?;
                    temp.insert(dir).clone()
                }
            };
            let p = dir.join(unique());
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
            let child = e.path();
            let (kind, id, hardlink) = if typ.is_dir() {
                let id = if let Some((metadata, id)) = links.reuse.remove(&child) {
                    if !unchanged(&metadata, &fs::symlink_metadata(&child)?) {
                        return Err(invalid("source directory changed"));
                    }
                    id
                } else {
                    let sub = publish_dir(&child, store, params, timestamps, depth + 1, links)?;
                    linked |= sub.linked;
                    if !links.resolved && !sub.linked {
                        link_free.push((child, sub.metadata, sub.id));
                    }
                    sub.id
                };
                (Kind::Directory, id, None)
            } else if typ.is_file() {
                let (id, hardlink, multiple) =
                    publish_file(&child, store, params, timestamps, links)?;
                linked |= multiple;
                (Kind::File, id, hardlink)
            } else {
                return Err(invalid("symlink/special source file unsupported"));
            };
            buffer.push(Entry {
                name,
                kind,
                id,
                hardlink,
            });
            if buffer.len() == SORT_RUN {
                flush(&mut buffer, &mut runs)?;
            }
        }
        let mut tree = Entries {
            store,
            entries: vec![],
            levels: vec![],
        };
        if runs.is_empty() {
            buffer.sort_by(|a, b| a.name.cmp(&b.name));
            for pair in buffer.windows(2) {
                if pair[0].name == pair[1].name {
                    return Err(invalid("sort order/duplicate"));
                }
            }
            for e in buffer {
                tree.add(e)?;
            }
        } else {
            if !buffer.is_empty() {
                flush(&mut buffer, &mut runs)?;
            }
            let dir = temp.clone().unwrap();
            while runs.len() > 64 {
                let mut next = vec![];
                for group in runs.chunks(64) {
                    let out = dir.join(unique());
                    merge(group, &out)?;
                    next.push(out);
                    for p in group {
                        fs::remove_file(p)?;
                    }
                }
                runs = next;
            }
            let sorted = dir.join("sorted");
            merge(&runs, &sorted)?;
            let mut reader = BufReader::new(File::open(sorted)?);
            while let Some(e) = read_entry(&mut reader)? {
                tree.add(e)?;
            }
        }
        if !unchanged(&before, &fs::symlink_metadata(path)?) {
            return Err(invalid("source directory changed"));
        }
        // The resolved pass revisits this directory, so it can reuse link-free children.
        if linked {
            links
                .reuse
                .extend(link_free.into_iter().map(|(p, m, id)| (p, (m, id))));
        }
        let id = tree.finish(selected(&before, timestamps, false))?;
        Ok((id, linked))
    })();
    let cleanup = temp.map_or(Ok(()), fs::remove_dir_all);
    let (id, linked) = result?;
    cleanup?;
    Ok(Published {
        id,
        linked,
        metadata: before,
    })
}
/// Publish the source tree's root directory and report whether it declares hardlinks.
fn publish_root(
    source: &Path,
    store: &Store,
    params: Params,
    timestamps: bool,
) -> Result<(Id, bool)> {
    let mut links = Hardlinks::new(source);
    let discovered = publish_dir(source, store, params, timestamps, 0, &mut links)?;
    if !links.resolve() {
        return Ok((discovered.id, false));
    }
    let root = publish_dir(source, store, params, timestamps, 0, &mut links)?;
    if !links.remaining.is_empty() {
        return Err(invalid("source hardlinks disappeared"));
    }
    Ok((root.id, true))
}
pub fn publish(source: &Path, store: &Store, params: Params, timestamps: bool) -> Result<Id> {
    params.validate()?;
    let source = source.canonicalize()?;
    let root = store.root.canonicalize()?;
    if source.starts_with(&root) || root.starts_with(&source) {
        return Err(invalid("source and store must not overlap"));
    }
    let _guard = store.writer_lock()?;
    let store = store.publication_batch()?;
    let (root, hardlinks) = publish_root(&source, &store, params, timestamps)?;
    let id = store.put_object(&Object::Snapshot {
        root,
        params,
        hardlinks,
    })?;
    store.publish_ref(id)?;
    Ok(id)
}
#[cfg(test)]
mod tests {
    use super::*;
    use mersync_store::{Format, Verify};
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
    fn batched_publication_preserves_immediate_store_snapshot_identity() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir_all(src.join("dir")).unwrap();
        fs::write(src.join("dir/file"), vec![42; 1024 * 1024]).unwrap();
        fs::hard_link(src.join("dir/file"), src.join("alias")).unwrap();
        for i in 0..300 {
            fs::write(src.join(format!("small-{i}")), format!("unique {i}")).unwrap();
        }
        for timestamps in [false, true] {
            let immediate = Store::new(t.path().join(format!("immediate-{timestamps}"))).unwrap();
            let (dir, hardlinks) =
                publish_root(&src, &immediate, Params::default(), timestamps).unwrap();
            assert!(hardlinks);
            let expected = immediate
                .put_object(&Object::Snapshot {
                    root: dir,
                    params: Params::default(),
                    hardlinks,
                })
                .unwrap();
            immediate.publish_ref(expected).unwrap();
            let batched = Store::new(t.path().join(format!("batched-{timestamps}"))).unwrap();
            assert_eq!(
                publish(&src, &batched, Params::default(), timestamps).unwrap(),
                expected
            );
            assert_eq!(batched.latest().unwrap(), expected);
            for verify in [Verify::Full, Verify::Fast] {
                let packed = Store::create(
                    t.path().join(format!("packed-{timestamps}-{verify:?}")),
                    Format::V2,
                )
                .unwrap()
                .with_verify(verify);
                for _ in 0..2 {
                    assert_eq!(
                        publish(&src, &packed, Params::default(), timestamps).unwrap(),
                        expected
                    );
                }
                assert_eq!(packed.latest().unwrap(), expected);
                // One pack per publication with new objects; the repeat adds none.
                assert_eq!(packed.pack_list().unwrap().len(), 1);
                assert_eq!(packed.index_list().unwrap().len(), 1);
                assert_eq!(packed.object(dir).unwrap(), immediate.object(dir).unwrap());
            }
        }
    }

    #[test]
    fn resolved_pass_reuses_link_free_directories_and_large_directories_spill() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir_all(src.join("a/linked")).unwrap();
        fs::create_dir_all(src.join("a/free/deep")).unwrap();
        fs::create_dir_all(src.join("wide")).unwrap();
        fs::write(src.join("a/free/deep/x"), b"x").unwrap();
        fs::write(src.join("a/linked/f"), vec![9; 5 << 20]).unwrap();
        fs::hard_link(src.join("a/linked/f"), src.join("g")).unwrap();
        for i in 0..SORT_RUN + 7 {
            fs::write(src.join(format!("wide/{i:x}")), i.to_string()).unwrap();
        }
        let store = Store::new(t.path().join("store")).unwrap();
        let batch = store.publication_batch().unwrap();
        let mut links = Hardlinks::new(&src);
        let first = publish_dir(&src, &batch, Params::default(), false, 0, &mut links).unwrap();
        assert!(first.linked);
        // Only link-free children of revisited directories are kept for reuse.
        let reused: Vec<_> = links.reuse.keys().cloned().collect();
        assert_eq!(reused, vec![src.join("a/free"), src.join("wide")]);
        assert!(links.resolve());
        let second = publish_dir(&src, &batch, Params::default(), false, 0, &mut links).unwrap();
        assert!(links.remaining.is_empty() && links.reuse.is_empty());
        assert_ne!(first.id, second.id);
        drop(batch);
        let other = Store::new(t.path().join("other")).unwrap();
        assert_eq!(
            publish(&src, &other, Params::default(), false).unwrap(),
            publish(&src, &store, Params::default(), false).unwrap()
        );
        assert_eq!(
            fs::read_dir(store.root.join("private/tmp"))
                .unwrap()
                .count(),
            0
        );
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
    #[test]
    fn hardlink_groups_are_deterministic_across_inode_numbers_and_pages() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
        let mut roots = vec![];
        for name in ["one", "two"] {
            let src = t.path().join(name);
            fs::create_dir_all(src.join("dir")).unwrap();
            fs::write(src.join("dir/file"), b"linked").unwrap();
            // dir- sorts before dir/file, but the recursive walker sees dir/file first.
            fs::hard_link(src.join("dir/file"), src.join("dir-")).unwrap();
            for i in 0..140 {
                fs::hard_link(src.join("dir/file"), src.join(format!("z{i:03}"))).unwrap();
            }
            fs::write(src.join("independent"), b"linked").unwrap();
            roots.push(publish(&src, &store, Params::default(), false).unwrap());
        }
        assert_eq!(roots[0], roots[1]);
        assert!(matches!(
            store.object(roots[0]).unwrap(),
            Object::Snapshot {
                hardlinks: true,
                ..
            }
        ));
        let src = t.path().join("one");
        let mut links = Hardlinks::new(&src);
        publish_dir(&src, &store, Params::default(), false, 0, &mut links).unwrap();
        assert!(links.resolve());
        let meta = fs::symlink_metadata(src.join("dir-")).unwrap();
        assert_eq!(
            links
                .file(&src.join("dir-"), &meta)
                .unwrap()
                .unwrap()
                .anchor,
            "dir-"
        );
        fs::remove_file(src.join("dir-")).unwrap();
        fs::write(src.join("dir-"), b"linked").unwrap();
        assert_ne!(
            publish(&src, &store, Params::default(), false).unwrap(),
            roots[0]
        );
    }

    #[test]
    fn refuses_changed_hardlink_relationships_after_prescan() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("a"), b"same").unwrap();
        fs::hard_link(src.join("a"), src.join("b")).unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
        let mut links = Hardlinks::new(&src);
        publish_dir(&src, &store, Params::default(), false, 0, &mut links).unwrap();
        assert!(links.resolve());
        fs::remove_file(src.join("b")).unwrap();
        fs::write(src.join("b"), b"same").unwrap();
        assert!(
            publish_file(&src.join("b"), &store, Params::default(), false, &mut links).is_err()
        );
    }
}
