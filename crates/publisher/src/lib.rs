use mersync_core::{
    Branch, Chunk, Entry as DirEntry, FANOUT, Id, Kind, MAX_DEPTH, Metadata, Object, OrInvalid,
    Params, Result, invalid,
};
use mersync_store::{Store, TempDir, open_nofollow, unique};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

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
            self.remaining.insert(path.to_owned(), key);
            let group = match self.groups.entry(key) {
                Entry::Vacant(v) => v.insert(LinkGroup {
                    anchor: relative,
                    members: 0,
                    metadata: metadata.clone(),
                    file: None,
                }),
                Entry::Occupied(o) => {
                    let group = o.into_mut();
                    if relative < group.anchor {
                        group.anchor = relative;
                    }
                    group
                }
            };
            if !unchanged(&group.metadata, metadata) {
                return Err(invalid("source hardlinks changed"));
            }
            group.members += 1;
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

/// Key deciding page boundaries (see `mersync_core::page_boundary`).
trait PageKey {
    fn page_key(&self) -> &[u8];
}
impl PageKey for DirEntry {
    fn page_key(&self) -> &[u8] {
        self.name.as_bytes()
    }
}
impl PageKey for Chunk {
    fn page_key(&self) -> &[u8] {
        &self.id.0
    }
}
impl PageKey for Branch {
    fn page_key(&self) -> &[u8] {
        &self.id.0
    }
}
impl PageKey for Id {
    fn page_key(&self) -> &[u8] {
        &self.0
    }
}
/// Builds a bounded-fanout tree bottom-up: items are grouped into leaf nodes, and node
/// references into parent nodes, writing each node as soon as it closes. A node closes
/// at a content-defined boundary or at `FANOUT` members, so edits only regroup nearby
/// nodes. `finish` returns the references of the top level for the caller to close
/// the tree.
struct Fanout<L, R, FL, FB> {
    leaves: Vec<L>,
    levels: Vec<Vec<R>>,
    leaf: FL,
    branch: FB,
}
impl<L: PageKey, R: PageKey, FL, FB> Fanout<L, R, FL, FB>
where
    FL: FnMut(Vec<L>) -> Result<R>,
    FB: FnMut(Vec<R>) -> Result<R>,
{
    fn new(leaf: FL, branch: FB) -> Self {
        Self {
            leaves: vec![],
            levels: vec![],
            leaf,
            branch,
        }
    }
    fn add(&mut self, item: L) -> Result<()> {
        let boundary = mersync_core::page_boundary(item.page_key(), 0);
        self.leaves.push(item);
        if boundary || self.leaves.len() == FANOUT {
            self.flush()?;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if !self.leaves.is_empty() {
            let node = (self.leaf)(std::mem::take(&mut self.leaves))?;
            self.push(node, 0)?;
        }
        Ok(())
    }
    fn push(&mut self, node: R, level: usize) -> Result<()> {
        if self.levels.len() <= level {
            self.levels.push(vec![]);
        }
        let boundary = mersync_core::page_boundary(node.page_key(), level + 1);
        self.levels[level].push(node);
        if boundary || self.levels[level].len() == FANOUT {
            let node = (self.branch)(std::mem::take(&mut self.levels[level]))?;
            self.push(node, level + 1)?;
        }
        Ok(())
    }
    /// Close partial nodes below the top level; returns the top level's references
    /// (empty when nothing was added).
    fn finish(mut self) -> Result<Vec<R>> {
        self.flush()?;
        let mut i = 0;
        while i + 1 < self.levels.len() {
            let nodes = std::mem::take(&mut self.levels[i]);
            if !nodes.is_empty() {
                let node = (self.branch)(nodes)?;
                self.push(node, i + 1)?;
            }
            i += 1;
        }
        Ok(self.levels.pop().unwrap_or_default())
    }
}
/// A chunk list leaf node over consecutive chunks.
fn chunk_leaf(store: &Store, leaves: Vec<Chunk>) -> Result<Branch> {
    let bytes = leaves.iter().map(|c| c.length).sum();
    let chunks = leaves.len() as u64;
    let id = store.put_object(&Object::ChunkListNode {
        leaves,
        branches: vec![],
    })?;
    Ok(Branch { id, bytes, chunks })
}
/// A chunk list branch node; byte and chunk totals are summed from its children.
fn chunk_branch(store: &Store, children: Vec<Branch>) -> Result<Branch> {
    let sum = |f: fn(&Branch) -> u64, what: &str| {
        children.iter().try_fold(0u64, |a, b| {
            a.checked_add(f(b))
                .ok_or_else(|| invalid(format!("chunk {what} overflow")))
        })
    };
    let (bytes, chunks) = (sum(|b| b.bytes, "bytes")?, sum(|b| b.chunks, "count")?);
    let id = store.put_object(&Object::ChunkListNode {
        leaves: vec![],
        branches: children,
    })?;
    Ok(Branch { id, bytes, chunks })
}
/// Publish a file; returns its ID, its hardlink anchor once resolved, and whether it
/// has several links.
fn publish_file(
    path: &Path,
    store: &Store,
    opt: Options,
    links: &mut Hardlinks,
) -> Result<(Id, Option<String>, bool)> {
    let params = opt.params;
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
    let mut f = open_nofollow(path)?;
    if !unchanged(&before, &f.metadata()?) {
        return Err(invalid("source file replaced before read"));
    }
    let mut size = 0u64;
    let mut tree = Fanout::new(|l| chunk_leaf(store, l), |b| chunk_branch(store, b));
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
        // Hashed buffers come back for reuse.
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(8);
            let (recycle, recycled) = std::sync::mpsc::channel::<Vec<u8>>();
            let worker = scope.spawn(move || {
                let mut h = mersync_core::file_hasher();
                for bytes in rx {
                    h.update(&bytes);
                    let _ = recycle.send(bytes);
                }
                h.finalize()
            });
            let result = mersync_chunker::split(&mut f, params, |bytes| {
                let mut buffer = recycled.try_recv().unwrap_or_default();
                buffer.clear();
                buffer.extend_from_slice(bytes);
                tx.send(buffer)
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
        digest: digest.into(),
        tree: {
            let mut top = tree.finish()?;
            match top.len() {
                0 => None,
                1 => Some(top.remove(0).id),
                _ => Some(chunk_branch(store, top)?.id),
            }
        },
        params,
        metadata: Metadata::selected(&before, opt.timestamps, true),
    })?;
    if let Some(group) = group {
        group.file = Some(id);
    }
    tracing::trace!("{}: {size} bytes as file {id}", path.display());
    Ok((id, hardlink, multiple))
}

/// Files at least this large compute their whole-file digest on a separate thread.
const PARALLEL_DIGEST: u64 = 4 << 20;
/// Directories with fewer entries are sorted in memory without spill files.
const SORT_RUN: usize = 4096;

fn read_entry(reader: &mut BufReader<File>) -> Result<Option<DirEntry>> {
    let mut s = String::new();
    let n = reader.read_line(&mut s)?;
    if n == 0 {
        return Ok(None);
    }
    if s.len() > 65536 {
        return Err(invalid("sort record limit"));
    }
    Ok(Some(serde_json::from_str(&s).or_invalid()?))
}
fn write_entry(writer: &mut impl Write, e: &DirEntry) -> Result<()> {
    serde_json::to_writer(&mut *writer, e).or_invalid()?;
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
struct Published {
    id: Id,
    /// The subtree contains a file with several links.
    linked: bool,
    metadata: fs::Metadata,
}
/// Publishing settings shared by the whole tree.
#[derive(Clone, Copy, Debug, Default)]
pub struct Options {
    pub params: Params,
    /// Preserve modification times.
    pub timestamps: bool,
    /// Directories at this depth (the root is 0) list their whole subtree as relative
    /// paths instead of referring to separate directory objects.
    pub max_depth: Option<usize>,
}
/// Sorted runs of directory entries spilled to disk, for directories larger than
/// one in-memory sort run. The spill directory is removed when this is dropped.
struct Spill<'a> {
    store: &'a Store,
    dir: Option<TempDir>,
    runs: Vec<PathBuf>,
}
impl Spill<'_> {
    /// Sort `buffer` and write it out as one run, leaving it empty.
    fn write(&mut self, buffer: &mut Vec<DirEntry>) -> Result<()> {
        buffer.sort_by(|a, b| a.name.cmp(&b.name));
        let dir = match &self.dir {
            Some(dir) => dir,
            None => self.dir.insert(self.store.temp_dir("sort")?),
        };
        let p = dir.path().join(unique());
        let mut w = BufWriter::new(File::create(&p)?);
        for e in buffer.drain(..) {
            write_entry(&mut w, &e)?;
        }
        w.flush()?;
        self.runs.push(p);
        Ok(())
    }
    /// Merge all runs (at most 64 at a time) into one sorted file and open it.
    fn merged(&mut self) -> Result<BufReader<File>> {
        let dir = self
            .dir
            .as_ref()
            .ok_or_else(|| invalid("no spilled runs"))?
            .path();
        while self.runs.len() > 64 {
            let mut next = vec![];
            for group in self.runs.chunks(64) {
                let out = dir.join(unique());
                merge(group, &out)?;
                next.push(out);
                for p in group {
                    fs::remove_file(p)?;
                }
            }
            self.runs = next;
        }
        let sorted = dir.join("sorted");
        merge(&self.runs, &sorted)?;
        Ok(BufReader::new(File::open(sorted)?))
    }
    fn close(self) -> Result<()> {
        self.dir.map_or(Ok(()), TempDir::close)
    }
}
/// Entries of one directory, collected before its object is written.
struct Listing {
    /// Entries not yet spilled, in read order.
    buffer: Vec<DirEntry>,
    /// The subtree contains a file with several links.
    linked: bool,
    /// Link-free subdirectories that a resolved pass can reuse.
    link_free: Vec<(PathBuf, fs::Metadata, Id)>,
}
/// Publish the children of `path` (its whole subtree when flattening at the depth
/// limit) and collect their entries, spilling sorted runs of large directories.
fn collect_entries(
    path: &Path,
    before: &fs::Metadata,
    store: &Store,
    opt: Options,
    depth: usize,
    links: &mut Hardlinks,
    spill: &mut Spill,
) -> Result<Listing> {
    let mut listing = Listing {
        buffer: vec![],
        linked: false,
        link_free: vec![],
    };
    // At the depth limit the whole subtree is listed here: each subdirectory becomes
    // an entry holding its metadata, followed by its contents as relative paths.
    let flatten = opt.max_depth.is_some_and(|max| depth >= max);
    // Directories to list, with their entry name prefix and its component count.
    let mut dirs = vec![(path.to_owned(), String::new(), 0, before.clone())];
    while let Some((dir, prefix, level, dir_before)) = dirs.pop() {
        for e in fs::read_dir(&dir)? {
            let e = e?;
            let name = e
                .file_name()
                .to_str()
                .ok_or_else(|| invalid("non-UTF-8 name"))?
                .to_owned();
            mersync_core::name_valid(&name)?;
            let name = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            let typ = e.file_type()?;
            let child = e.path();
            let (kind, id, hardlink) = if typ.is_dir() && flatten {
                if depth + level + 1 > MAX_DEPTH {
                    return Err(invalid("source depth limit"));
                }
                let meta = fs::symlink_metadata(&child)?;
                if !meta.is_dir() {
                    return Err(invalid("source directory type changed"));
                }
                let id = store.put_object(&Object::Directory {
                    metadata: Metadata::selected(&meta, opt.timestamps, false),
                    entries: vec![],
                    pages: vec![],
                })?;
                dirs.push((child, name.clone(), level + 1, meta));
                (Kind::Directory, id, None)
            } else if typ.is_dir() {
                let id = if let Some((metadata, id)) = links.reuse.remove(&child) {
                    if !unchanged(&metadata, &fs::symlink_metadata(&child)?) {
                        return Err(invalid("source directory changed"));
                    }
                    id
                } else {
                    let sub = publish_dir(&child, store, opt, depth + 1, links)?;
                    listing.linked |= sub.linked;
                    if !links.resolved && !sub.linked {
                        listing.link_free.push((child, sub.metadata, sub.id));
                    }
                    sub.id
                };
                (Kind::Directory, id, None)
            } else if typ.is_file() {
                let (id, hardlink, multiple) = publish_file(&child, store, opt, links)?;
                listing.linked |= multiple;
                (Kind::File, id, hardlink)
            } else {
                return Err(invalid("symlink/special source file unsupported"));
            };
            listing.buffer.push(DirEntry {
                name,
                kind,
                id,
                hardlink,
            });
            if listing.buffer.len() == SORT_RUN {
                spill.write(&mut listing.buffer)?;
            }
        }
        if !prefix.is_empty() && !unchanged(&dir_before, &fs::symlink_metadata(&dir)?) {
            return Err(invalid("source directory changed"));
        }
    }
    Ok(listing)
}
fn publish_dir(
    path: &Path,
    store: &Store,
    opt: Options,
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
    let mut spill = Spill {
        store,
        dir: None,
        runs: vec![],
    };
    let Listing {
        mut buffer,
        linked,
        link_free,
    } = collect_entries(path, &before, store, opt, depth, links, &mut spill)?;
    // A directory with at most FANOUT entries is one object holding its entries;
    // larger ones refer to neutral-metadata pages.
    if spill.runs.is_empty() {
        buffer.sort_by(|a, b| a.name.cmp(&b.name));
        if buffer.windows(2).any(|pair| pair[0].name == pair[1].name) {
            return Err(invalid("sort order/duplicate"));
        }
    }
    let (entries, pages) = if spill.runs.is_empty() && buffer.len() <= FANOUT {
        (buffer, vec![])
    } else {
        let page = |entries, pages| {
            store.put_object(&Object::Directory {
                metadata: Metadata::default(),
                entries,
                pages,
            })
        };
        let mut tree = Fanout::new(|e| page(e, vec![]), |p| page(vec![], p));
        if spill.runs.is_empty() {
            for e in buffer {
                tree.add(e)?;
            }
        } else {
            if !buffer.is_empty() {
                spill.write(&mut buffer)?;
            }
            let mut reader = spill.merged()?;
            while let Some(e) = read_entry(&mut reader)? {
                tree.add(e)?;
            }
        }
        (vec![], tree.finish()?)
    };
    spill.close()?;
    if !unchanged(&before, &fs::symlink_metadata(path)?) {
        return Err(invalid("source directory changed"));
    }
    let id = store.put_object(&Object::Directory {
        metadata: Metadata::selected(&before, opt.timestamps, false),
        entries,
        pages,
    })?;
    // The resolved pass revisits this directory, so it can reuse link-free children.
    if linked {
        links
            .reuse
            .extend(link_free.into_iter().map(|(p, m, id)| (p, (m, id))));
    }
    Ok(Published {
        id,
        linked,
        metadata: before,
    })
}
/// Publish the source tree's root directory and report whether it declares hardlinks.
fn publish_root(source: &Path, store: &Store, opt: Options) -> Result<(Id, bool)> {
    let mut links = Hardlinks::new(source);
    let discovered = publish_dir(source, store, opt, 0, &mut links)?;
    if !links.resolve() {
        return Ok((discovered.id, false));
    }
    let root = publish_dir(source, store, opt, 0, &mut links)?;
    if !links.remaining.is_empty() {
        return Err(invalid("source hardlinks disappeared"));
    }
    Ok((root.id, true))
}
pub fn publish(source: &Path, store: &Store, params: Params, timestamps: bool) -> Result<Id> {
    let opt = Options {
        params,
        timestamps,
        max_depth: None,
    };
    publish_named(source, store, opt, None)
}

/// Publish with an optional new named reference, under the same writer lock.
pub fn publish_named(source: &Path, store: &Store, opt: Options, name: Option<&str>) -> Result<Id> {
    let params = opt.params;
    params.validate()?;
    if opt.max_depth == Some(0) {
        // Root entries are installed one by one, so the root itself stays a directory.
        return Err(invalid("max depth must be at least 1"));
    }
    let source = source.canonicalize()?;
    let root = store.root.canonicalize()?;
    if source.starts_with(&root) || root.starts_with(&source) {
        return Err(invalid("source and store must not overlap"));
    }
    let _guard = store.writer_lock()?;
    if let Some(name) = name {
        store.check_new_ref(name)?;
    }
    let store = store.publication_batch()?;
    let (root, hardlinks) = publish_root(&source, &store, opt)?;
    let id = store.put_object(&Object::Snapshot {
        root,
        params,
        hardlinks,
    })?;
    if let Some(name) = name {
        store.create_ref(name, id)?;
    }
    store.publish_ref(id)?;
    tracing::debug!("published snapshot {id} (root directory {root}, hardlinks {hardlinks})");
    Ok(id)
}
#[cfg(test)]
mod tests {
    use super::*;
    use mersync_store::Verify;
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
    fn standalone_and_batched_publication_agree_in_both_verify_modes() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir_all(src.join("dir")).unwrap();
        fs::write(src.join("dir/file"), vec![42; 1024 * 1024]).unwrap();
        fs::hard_link(src.join("dir/file"), src.join("alias")).unwrap();
        // More entries than one directory page holds.
        for i in 0..150 {
            fs::write(src.join(format!("small-{i}")), format!("unique {i}")).unwrap();
        }
        for timestamps in [false, true] {
            // Standalone writes make every object durable on its own.
            let standalone = Store::new(t.path().join(format!("standalone-{timestamps}"))).unwrap();
            let (dir, hardlinks) = publish_root(
                &src,
                &standalone,
                Options {
                    timestamps,
                    ..Options::default()
                },
            )
            .unwrap();
            assert!(hardlinks);
            let expected = standalone
                .put_object(&Object::Snapshot {
                    root: dir,
                    params: Params::default(),
                    hardlinks,
                })
                .unwrap();
            for verify in [Verify::Full, Verify::Fast] {
                let batched = Store::new(t.path().join(format!("batched-{timestamps}-{verify:?}")))
                    .unwrap()
                    .with_verify(verify);
                for _ in 0..2 {
                    assert_eq!(
                        publish(&src, &batched, Params::default(), timestamps).unwrap(),
                        expected
                    );
                }
                assert_eq!(batched.latest().unwrap(), expected);
                // One pack per publication with new objects; the repeat adds none.
                assert_eq!(batched.pack_list().unwrap().len(), 1);
                assert_eq!(batched.index_list().unwrap().len(), 1);
                assert_eq!(
                    batched.object(dir).unwrap(),
                    standalone.object(dir).unwrap()
                );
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
        let first = publish_dir(&src, &batch, Options::default(), 0, &mut links).unwrap();
        assert!(first.linked);
        // Only link-free children of revisited directories are kept for reuse.
        let reused: Vec<_> = links.reuse.keys().cloned().collect();
        assert_eq!(reused, vec![src.join("a/free"), src.join("wide")]);
        assert!(links.resolve());
        let second = publish_dir(&src, &batch, Options::default(), 0, &mut links).unwrap();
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

    /// Every object ID listed by the store's indexes.
    fn stored(store: &Store) -> std::collections::BTreeSet<Id> {
        store
            .index_list()
            .unwrap()
            .iter()
            .flat_map(|n| store.pack_index_file(*n).unwrap().entries)
            .map(|(id, _)| id)
            .collect()
    }
    fn count(store: &Store, ids: &std::collections::BTreeSet<Id>, kind: &str) -> usize {
        ids.iter()
            .filter(|id| {
                matches!(
                    (kind, store.object(**id)),
                    ("dir", Ok(Object::Directory { .. }))
                        | ("chunks", Ok(Object::ChunkListNode { .. }))
                )
            })
            .count()
    }
    #[test]
    fn inserting_an_entry_or_bytes_only_rewrites_nearby_pages() {
        let t = tempfile::tempdir().unwrap();
        let src = t.path().join("source");
        fs::create_dir_all(src.join("wide")).unwrap();
        for i in 0..3000 {
            fs::write(src.join(format!("wide/{i:05}")), i.to_string()).unwrap();
        }
        // About 10,000 chunks of 64-256 bytes: several levels of chunk lists.
        let params = Params {
            min: 64,
            max: 256,
            mask_bits: 7,
            ..Params::default()
        };
        let mut big = mersync_testkit::pseudo_random(5, 1 << 20);
        fs::write(src.join("big"), &big).unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
        publish(&src, &store, params, false).unwrap();
        let before = stored(&store);
        assert!(count(&store, &before, "dir") > 3000 / FANOUT);
        assert!(count(&store, &before, "chunks") > 100);
        fs::write(src.join("wide/01500a"), b"inserted").unwrap();
        big.splice(1000..1000, *b"inserted bytes");
        fs::write(src.join("big"), &big).unwrap();
        publish(&src, &store, params, false).unwrap();
        let new: std::collections::BTreeSet<_> =
            stored(&store).difference(&before).copied().collect();
        // A leaf page, its parent page, the directory and the root directory.
        assert!(
            count(&store, &new, "dir") <= 5,
            "{} directory objects",
            count(&store, &new, "dir")
        );
        // The changed leaf list(s) plus their parents, not every later list.
        assert!(
            count(&store, &new, "chunks") <= 6,
            "{} chunk lists",
            count(&store, &new, "chunks")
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
        publish_dir(&src, &store, Options::default(), 0, &mut links).unwrap();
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
        publish_dir(&src, &store, Options::default(), 0, &mut links).unwrap();
        assert!(links.resolve());
        fs::remove_file(src.join("b")).unwrap();
        fs::write(src.join("b"), b"same").unwrap();
        assert!(publish_file(&src.join("b"), &store, Options::default(), &mut links).is_err());
    }
}
