//! Store layout v1: objects appended to immutable pack files.
//!
//! ```text
//! v1/refs/latest            snapshot root hash + LF
//! v1/refs/indexes           live index IDs, one lowercase hash + LF each, sorted
//! v1/refs/lookup            index-list generation and selective lookup root
//! v1/lookup/<prefix>/<hash>.lix      bounded hash-routed location page
//! v1/packs/<pack>.pack      concatenated object bytes; <pack> hashes the whole pack
//! v1/packs/<index>.idx      object locations in one or more packs (see `encode_index`)
//! private/index.db          publisher lookup table, rebuilt from the idx files
//! ```
//!
//! A publication appends new objects to one temporary pack, then makes the pack, an
//! index covering it, the index list and finally the refs durable in that order.
//! Small indexes are merged as they accumulate (pack bytes are never copied for
//! this). Cold syncs use compact indexes; selective readers locate objects through
//! bounded lookup pages and fetch their byte ranges. GC rewrites dead packs.
use super::*;
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::FileExt,
    sync::{Arc, Mutex},
};

pub const INDEX_LIST: &str = "v1/refs/indexes";
const INDEX_MAGIC: &[u8; 8] = b"MSYNCIX1";
const PACK_REF: usize = 32 + 8;
const ENTRY: usize = 32 + 4 + 8 + 4;
/// A pack is closed when it would exceed either bound.
pub const MAX_PACK_BYTES: u64 = 1 << 30;
pub const MAX_PACK_OBJECTS: usize = 1 << 20;
pub const MAX_INDEX_ENTRIES: usize = 1 << 20;
const MAX_INDEX_PACKS: usize = 1 << 16;
pub const MAX_INDEX_BYTES: usize =
    8 + 4 + PACK_REF * MAX_INDEX_PACKS + 8 + ENTRY * MAX_INDEX_ENTRIES;
pub const MAX_INDEX_LIST_BYTES: usize = 65 * (1 << 20);
/// Indexes with fewer entries are merged in tiers of similar size: once
/// `MERGE_INDEXES` share a tier they become one index of the next tier, so a client
/// downloads each location only a few times however many publications it skips.
const SMALL_INDEX: u64 = 1 << 16;
const MERGE_INDEXES: usize = 8;
/// Assign an index entry count to a merge tier, treating an empty index as one entry.
fn tier(entries: u64) -> u32 {
    entries.max(1).ilog(MERGE_INDEXES as u64)
}
/// Packs with less live data are consolidated by GC once `SMALL_PACKS` accumulate.
const SMALL_PACK: u64 = 64 << 20;
const SMALL_PACKS: usize = 16;

/// Location of one object inside a pack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Location {
    pub pack: Id,
    pub offset: u64,
    pub length: u32,
}
/// A parsed index: pack lengths and entries strictly sorted by object ID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackIndex {
    pub packs: BTreeMap<Id, u64>,
    pub entries: Vec<(Id, Location)>,
}

/// Return the local path of a named pack or index with the supplied extension.
pub fn pack_path(root: &Path, name: Id, ext: &str) -> PathBuf {
    root.join("v1/packs").join(format!("{name}.{ext}"))
}
/// Return the relative v1 URL of a named pack or index with the supplied extension.
pub fn pack_url(name: Id, ext: &str) -> String {
    format!("v1/packs/{name}.{ext}")
}
/// Hash encoded index bytes using the pack-index domain.
pub fn index_id(bytes: &[u8]) -> Id {
    mersync_core::hash("pack-index", bytes)
}

/// Encode an index in the v1 binary format.
///
/// `magic | pack count u32 | (pack id, pack length u64)* | entry count u64 |
/// (object id, pack ordinal u32, offset u64, length u32)*`, big-endian. Packs and
/// entries are strictly sorted by ID; the file is named by `index_id` of its bytes.
pub fn encode_index(index: &PackIndex) -> Vec<u8> {
    let ordinal: BTreeMap<Id, u32> = index
        .packs
        .keys()
        .enumerate()
        .map(|(i, p)| (*p, i as u32))
        .collect();
    let mut b = Vec::with_capacity(20 + PACK_REF * index.packs.len() + ENTRY * index.entries.len());
    b.extend_from_slice(INDEX_MAGIC);
    b.extend_from_slice(&(index.packs.len() as u32).to_be_bytes());
    for (pack, len) in &index.packs {
        b.extend_from_slice(&pack.0);
        b.extend_from_slice(&len.to_be_bytes());
    }
    b.extend_from_slice(&(index.entries.len() as u64).to_be_bytes());
    for (id, loc) in &index.entries {
        b.extend_from_slice(&id.0);
        b.extend_from_slice(&ordinal[&loc.pack].to_be_bytes());
        b.extend_from_slice(&loc.offset.to_be_bytes());
        b.extend_from_slice(&loc.length.to_be_bytes());
    }
    b
}
/// Validate an untrusted index named `name`. Object bytes are verified separately.
pub fn parse_index(b: &[u8], name: Id) -> Result<PackIndex> {
    let bad = || invalid("invalid pack index");
    if b.len() < 20 || &b[..8] != INDEX_MAGIC || index_id(b) != name {
        return Err(bad());
    }
    let count = u32::from_be_bytes(b[8..12].try_into().unwrap()) as usize;
    if count > MAX_INDEX_PACKS || b.len() < 12 + PACK_REF * count + 8 {
        return Err(bad());
    }
    let mut packs = BTreeMap::new();
    let mut order = Vec::with_capacity(count);
    for p in b[12..12 + PACK_REF * count].chunks_exact(PACK_REF) {
        let pack = Id(p[..32].try_into().unwrap());
        if order.last().is_some_and(|last| *last >= pack) {
            return Err(bad());
        }
        order.push(pack);
        packs.insert(pack, u64::from_be_bytes(p[32..].try_into().unwrap()));
    }
    let at = 12 + PACK_REF * count;
    let n = u64::from_be_bytes(b[at..at + 8].try_into().unwrap());
    if n > MAX_INDEX_ENTRIES as u64 || (b.len() - at - 8) as u64 != ENTRY as u64 * n {
        return Err(bad());
    }
    let mut entries: Vec<(Id, Location)> = Vec::with_capacity(n as usize);
    for e in b[at + 8..].chunks_exact(ENTRY) {
        let id = Id(e[..32].try_into().unwrap());
        let ordinal = u32::from_be_bytes(e[32..36].try_into().unwrap()) as usize;
        let offset = u64::from_be_bytes(e[36..44].try_into().unwrap());
        let length = u32::from_be_bytes(e[44..48].try_into().unwrap());
        let pack = *order.get(ordinal).ok_or_else(bad)?;
        if length == 0
            || length as usize > MAX_CHUNK.max(MAX_METADATA)
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > packs[&pack])
            || entries.last().is_some_and(|(last, _)| *last >= id)
        {
            return Err(bad());
        }
        entries.push((
            id,
            Location {
                pack,
                offset,
                length,
            },
        ));
    }
    Ok(PackIndex { packs, entries })
}
/// Encode sorted index IDs as lowercase hashes, each followed by a newline.
pub fn encode_list(ids: &BTreeSet<Id>) -> Vec<u8> {
    ids.iter()
        .flat_map(|p| format!("{p}\n").into_bytes())
        .collect()
}
/// Parse an index list, rejecting malformed references, duplicates, and unsorted IDs.
pub fn parse_list(b: &[u8]) -> Result<BTreeSet<Id>> {
    if !b.len().is_multiple_of(65) {
        return Err(invalid("invalid index list"));
    }
    let mut out = BTreeSet::new();
    let mut last = None;
    for line in b.chunks_exact(65) {
        let id = parse_ref(line)?;
        if last.is_some_and(|l| l >= id) {
            return Err(invalid("unsorted/duplicate index list"));
        }
        last = Some(id);
        out.insert(id);
    }
    Ok(out)
}

/// Publisher-side lookup table, derived from the published idx files.
pub(super) struct Index {
    db: Mutex<Connection>,
}
type Row = (Vec<u8>, u64, u32);
/// Read pack ID bytes, offset, and length from three consecutive database columns.
fn location(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<Row> {
    Ok((row.get(at)?, row.get(at + 1)?, row.get(at + 2)?))
}
/// Convert a database location tuple, validating the pack ID length.
fn to_location((pack, offset, length): Row) -> Result<Location> {
    Ok(Location {
        pack: blob_id(pack)?,
        offset,
        length,
    })
}
impl Index {
    /// Open or create the derived publisher lookup database without rebuilding it.
    /// Refreshing its contents requires the store writer lock.
    pub(super) fn open(root: &Path) -> Result<Arc<Self>> {
        let db = Connection::open_with_flags(
            root.join("private/index.db"),
            rusqlite::OpenFlags::default() | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sql)?;
        // Derived state: durability comes from the idx files and the index list.
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=10000;
            CREATE TABLE IF NOT EXISTS indexes (id BLOB PRIMARY KEY, entries INTEGER NOT NULL)
                WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS objects (id BLOB PRIMARY KEY, pack BLOB NOT NULL,
                offset INTEGER NOT NULL, length INTEGER NOT NULL) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS objects_pack ON objects(pack, offset);",
        )
        .map_err(sql)?;
        // Rebuilding is only safe under the writer lock (see `Store::writer_lock`):
        // GC rewrites locations while holding it.
        Ok(Arc::new(Self { db: Mutex::new(db) }))
    }
    /// Lock the publisher lookup database, returning an error if the mutex is poisoned.
    fn conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.db.lock().map_err(|_| invalid("pack index poisoned"))
    }
    /// Rebuild when the indexed files differ from the published list.
    /// The caller must hold the store writer lock.
    pub(super) fn refresh(&self, root: &Path) -> Result<()> {
        let list = read_list(root)?;
        let indexed = {
            let c = self.conn()?;
            let mut stmt = c.prepare("SELECT id FROM indexes").map_err(sql)?;
            stmt.query_map([], |r| r.get::<_, Vec<u8>>(0))
                .map_err(sql)?
                .map(|r| blob_id(r.map_err(sql)?))
                .collect::<Result<BTreeSet<_>>>()?
        };
        if indexed == list {
            return Ok(());
        }
        let mut c = self.conn()?;
        let tx = c.transaction().map_err(sql)?;
        tx.execute_batch("DELETE FROM objects; DELETE FROM indexes;")
            .map_err(sql)?;
        for name in &list {
            let index = read_index(root, *name)?;
            insert(&tx, &index.entries, false)?;
            tx.execute(
                "INSERT INTO indexes VALUES (?1,?2)",
                params![&name.0[..], index.entries.len() as u64],
            )
            .map_err(sql)?;
        }
        tx.commit().map_err(sql)
    }
    /// Force a rebuild on the next open, e.g. while GC rewrites locations.
    fn invalidate(&self) -> Result<()> {
        self.conn()?
            .execute("DELETE FROM indexes", [])
            .map_err(sql)?;
        Ok(())
    }
    /// Look up an object's published pack location, or return `None` if it is not indexed.
    pub(super) fn get(&self, id: Id) -> Result<Option<Location>> {
        self.conn()?
            .query_row(
                "SELECT pack, offset, length FROM objects WHERE id=?1",
                params![&id.0[..]],
                |r| location(r, 0),
            )
            .optional()
            .map_err(sql)?
            .map(to_location)
            .transpose()
    }
    /// List published index IDs and entry counts below the small-index merge threshold.
    fn small(&self) -> Result<Vec<(Id, u64)>> {
        let c = self.conn()?;
        let mut stmt = c
            .prepare("SELECT id, entries FROM indexes WHERE entries < ?1")
            .map_err(sql)?;
        stmt.query_map([SMALL_INDEX], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, u64>(1)?))
        })
        .map_err(sql)?
        .map(|r| {
            let (id, n) = r.map_err(sql)?;
            Ok((blob_id(id)?, n))
        })
        .collect()
    }
    /// Record new locations and replace `removed` indexes by `added` ones.
    fn update(
        &self,
        entries: &[(Id, Location)],
        removed: &BTreeSet<Id>,
        added: &[(Id, u64)],
    ) -> Result<()> {
        let mut c = self.conn()?;
        let tx = c.transaction().map_err(sql)?;
        insert(&tx, entries, true)?;
        for id in removed {
            tx.execute("DELETE FROM indexes WHERE id=?1", params![&id.0[..]])
                .map_err(sql)?;
        }
        for (id, n) in added {
            tx.execute(
                "INSERT OR REPLACE INTO indexes VALUES (?1,?2)",
                params![&id.0[..], n],
            )
            .map_err(sql)?;
        }
        tx.commit().map_err(sql)
    }
    /// List distinct pack IDs referenced by the lookup table in ID order.
    fn packs(&self) -> Result<Vec<Id>> {
        let c = self.conn()?;
        let mut stmt = c
            .prepare("SELECT DISTINCT pack FROM objects ORDER BY pack")
            .map_err(sql)?;
        stmt.query_map([], |r| r.get::<_, Vec<u8>>(0))
            .map_err(sql)?
            .map(|r| blob_id(r.map_err(sql)?))
            .collect()
    }
    /// Run a parameterized query yielding object IDs and validated pack locations.
    fn query(&self, sql_text: &str, args: impl rusqlite::Params) -> Result<Vec<(Id, Location)>> {
        let c = self.conn()?;
        let mut stmt = c.prepare(sql_text).map_err(sql)?;
        stmt.query_map(args, |r| Ok((r.get::<_, Vec<u8>>(0)?, location(r, 1)?)))
            .map_err(sql)?
            .map(|r| {
                let (id, loc) = r.map_err(sql)?;
                Ok((blob_id(id)?, to_location(loc)?))
            })
            .collect()
    }
    /// List indexed objects in a pack ordered by byte offset.
    fn in_pack(&self, pack: Id) -> Result<Vec<(Id, Location)>> {
        self.query(
            "SELECT id, pack, offset, length FROM objects WHERE pack=?1 ORDER BY offset",
            [&pack.0[..]],
        )
    }
    /// Delete lookup rows for a pack without removing the pack file itself.
    fn remove_pack(&self, pack: Id) -> Result<()> {
        self.conn()?
            .execute("DELETE FROM objects WHERE pack=?1", params![&pack.0[..]])
            .map_err(sql)?;
        Ok(())
    }
    /// Up to `limit` locations with IDs above `after`, in ID order.
    pub(super) fn page(&self, after: Option<Id>, limit: usize) -> Result<Vec<(Id, Location)>> {
        let after = after.map_or(vec![], |id| id.0.to_vec());
        self.query(
            "SELECT id, pack, offset, length FROM objects WHERE id > ?1 ORDER BY id LIMIT ?2",
            params![after, limit as u64],
        )
    }
}
/// Rebuilds keep an object's first listed location; GC moves replace it.
fn insert(tx: &rusqlite::Transaction<'_>, entries: &[(Id, Location)], replace: bool) -> Result<()> {
    let mut stmt = tx
        .prepare_cached(if replace {
            "INSERT OR REPLACE INTO objects VALUES (?1,?2,?3,?4)"
        } else {
            "INSERT OR IGNORE INTO objects VALUES (?1,?2,?3,?4)"
        })
        .map_err(sql)?;
    for (id, loc) in entries {
        stmt.execute(params![&id.0[..], &loc.pack.0[..], loc.offset, loc.length])
            .map_err(sql)?;
    }
    Ok(())
}
/// Merge `others` into `index` unless the result would name more than `max_packs`
/// packs. Earlier locations win for duplicate IDs. Returns whether it merged.
fn merge_into(index: &mut PackIndex, others: Vec<PackIndex>, max_packs: usize) -> bool {
    let mut packs = index.packs.clone();
    for other in &others {
        packs.extend(&other.packs);
    }
    if packs.len() > max_packs {
        return false;
    }
    let mut all: BTreeMap<Id, Location> = index.entries.drain(..).collect();
    for (id, loc) in others.into_iter().flat_map(|o| o.entries) {
        all.entry(id).or_insert(loc);
    }
    index.packs = packs;
    index.entries = all.into_iter().collect();
    true
}
/// Split ID-sorted entries into indexes naming at most `max_packs` packs each.
fn split_by_packs(
    entries: Vec<(Id, Location)>,
    lengths: &BTreeMap<Id, u64>,
    max_packs: usize,
) -> Vec<PackIndex> {
    let mut out = vec![PackIndex::default()];
    for (id, loc) in entries {
        let current = out.last_mut().unwrap();
        if !current.packs.contains_key(&loc.pack) && current.packs.len() == max_packs {
            out.push(PackIndex::default());
        }
        let current = out.last_mut().unwrap();
        current.packs.insert(loc.pack, lengths[&loc.pack]);
        current.entries.push((id, loc));
    }
    out.retain(|i| !i.entries.is_empty());
    out
}
/// Read and parse the published index list within its byte size limit.
pub(super) fn read_list(root: &Path) -> Result<BTreeSet<Id>> {
    parse_list(&bounded_read(&root.join(INDEX_LIST), MAX_INDEX_LIST_BYTES)?)
}
/// Read a bounded index file and validate its encoding and content-derived name.
pub(super) fn read_index(root: &Path, name: Id) -> Result<PackIndex> {
    parse_index(
        &bounded_read(&pack_path(root, name, "idx"), MAX_INDEX_BYTES)?,
        name,
    )
}
/// Write a file durably under `dir` without syncing `dir` itself.
fn write_synced(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let temp = dir.join(format!(".tmp-{}", unique()));
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(&temp, dir.join(name))?;
    Ok(())
}

/// An open temporary pack. Dropping it discards the unpublished bytes.
pub(super) struct Writer {
    file: File,
    temp: PathBuf,
    hasher: blake3::Hasher,
    len: u64,
    entries: BTreeMap<Id, (u64, u32)>,
}
impl Drop for Writer {
    /// Attempt to remove the temporary pack file, ignoring cleanup errors.
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.temp);
    }
}
impl Writer {
    /// Create an empty temporary pack in the store's private temporary directory.
    pub(super) fn new(root: &Path) -> Result<Self> {
        let temp = root.join("private/tmp").join(format!("{}.pack", unique()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&temp)?;
        Ok(Self {
            file,
            temp,
            hasher: mersync_core::pack_hasher(),
            len: 0,
            entries: BTreeMap::new(),
        })
    }
    /// Check whether adding `next` bytes would exceed a nonempty pack's byte or object bound.
    fn full(&self, next: usize, max_bytes: u64) -> bool {
        !self.entries.is_empty()
            && (self.len + next as u64 > max_bytes || self.entries.len() >= MAX_PACK_OBJECTS)
    }
    /// Append bytes and record their offset under `id`, updating the pack hash and length.
    /// The caller is responsible for size limits and duplicate-ID checks.
    fn append(&mut self, id: Id, b: &[u8]) -> Result<()> {
        self.file.write_all_at(b, self.len)?;
        self.hasher.update(b);
        self.entries.insert(id, (self.len, b.len() as u32));
        self.len += b.len() as u64;
        Ok(())
    }
    /// Return an object's offset and length in this unpublished pack, if present.
    pub(super) fn get(&self, id: Id) -> Option<(u64, u32)> {
        self.entries.get(&id).copied()
    }
    /// Read exactly `length` bytes at `offset` from the temporary pack.
    pub(super) fn read(&self, offset: u64, length: u32) -> Result<Vec<u8>> {
        let mut b = vec![0; length as usize];
        self.file.read_exact_at(&mut b, offset)?;
        Ok(b)
    }
}

impl Store {
    /// Return the publisher lookup table.
    ///
    /// # Panics
    /// Panics if this store is not a published pack store.
    pub(super) fn pack_index(&self) -> &Index {
        self.packs.as_ref().expect("v1 store")
    }
    /// Return the shared publication-batch writer slot, if batching is enabled.
    fn pack_writer(&self) -> Option<&Arc<Mutex<Option<Writer>>>> {
        self.writer.as_ref()
    }
    /// Look up an object in the published pack index, excluding pending batch entries.
    pub(super) fn pack_locate(&self, id: Id) -> Result<Option<Location>> {
        self.pack_index().get(id)
    }
    /// Read an object from the pending batch or published packs within `limit` bytes.
    /// Return `None` if absent; the caller verifies the object digest.
    pub(super) fn pack_read(&self, id: Id, limit: usize) -> Result<Option<Vec<u8>>> {
        if let Some(writer) = self.pack_writer() {
            let w = writer.lock().map_err(|_| invalid("pack writer poisoned"))?;
            if let Some((offset, length)) = w.as_ref().and_then(|w| w.get(id)) {
                if length as usize > limit {
                    return Err(invalid("object size limit"));
                }
                return w.as_ref().unwrap().read(offset, length).map(Some);
            }
        }
        let Some(loc) = self.pack_locate(id)? else {
            return Ok(None);
        };
        if loc.length as usize > limit {
            return Err(invalid("object size limit"));
        }
        self.read_location(loc).map(Some)
    }
    /// Read a located byte range from a published pack.
    /// The caller must bound the length and verify the returned object's digest.
    pub fn read_location(&self, loc: Location) -> Result<Vec<u8>> {
        let path = pack_path(&self.root, loc.pack, "pack");
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(invalid("pack is not a regular file"));
        }
        let mut b = vec![0; loc.length as usize];
        open_nofollow(path)?.read_exact_at(&mut b, loc.offset)?;
        Ok(b)
    }
    /// Check for an object in the pending batch or published lookup table without reading it.
    pub(super) fn pack_contains(&self, id: Id) -> Result<bool> {
        if let Some(writer) = self.pack_writer()
            && writer
                .lock()
                .map_err(|_| invalid("pack writer poisoned"))?
                .as_ref()
                .is_some_and(|w| w.get(id).is_some())
        {
            return Ok(true);
        }
        Ok(self.pack_locate(id)?.is_some())
    }
    /// Reuse an existing object after verification, or append new bytes to a pack.
    /// Publish standalone writes immediately and flush a batch pack when it reaches a bound.
    pub(super) fn pack_put(&self, id: Id, b: &[u8]) -> Result<()> {
        let Some(writer) = self.pack_writer() else {
            // Standalone writes are immediately durable as a one-object pack.
            if let Some(loc) = self.pack_locate(id)? {
                return self.check_existing(loc.length as u64, || self.read_location(loc), b);
            }
            let mut w = Writer::new(&self.root)?;
            w.append(id, b)?;
            return self.publish_pack(w);
        };
        let mut guard = writer.lock().map_err(|_| invalid("pack writer poisoned"))?;
        if let Some((offset, length)) = guard.as_ref().and_then(|w| w.get(id)) {
            let w = guard.as_ref().unwrap();
            return self
                .check_existing(length as u64, || w.read(offset, length), b)
                .map_err(|_| invalid("pending object corruption"));
        }
        if let Some(loc) = self.pack_locate(id)? {
            return self.check_existing(loc.length as u64, || self.read_location(loc), b);
        }
        if guard
            .as_ref()
            .is_some_and(|w| w.full(b.len(), self.config.max_pack_bytes))
        {
            self.publish_pack(guard.take().unwrap())?;
        }
        if guard.is_none() {
            *guard = Some(Writer::new(&self.root)?);
        }
        guard.as_mut().unwrap().append(id, b)
    }
    /// Publish the batch's pending pack, if any, and clear its writer slot.
    pub(super) fn flush_pack(&self) -> Result<()> {
        if let Some(writer) = self.pack_writer() {
            let mut guard = writer.lock().map_err(|_| invalid("pack writer poisoned"))?;
            if let Some(w) = guard.take() {
                self.publish_pack(w)?;
            }
        }
        Ok(())
    }
    /// Install a pack's bytes durably under its content name.
    fn install_pack(&self, w: Writer) -> Result<PackIndex> {
        w.file.sync_all()?;
        let pack = Id(*w.hasher.finalize().as_bytes());
        let path = pack_path(&self.root, pack, "pack");
        // Equal names imply equal contents; an existing pack is kept.
        if !path.exists() {
            fs::rename(&w.temp, &path)?;
        }
        let entries = w
            .entries
            .iter()
            .map(|(id, &(offset, length))| {
                (
                    *id,
                    Location {
                        pack,
                        offset,
                        length,
                    },
                )
            })
            .collect();
        Ok(PackIndex {
            packs: [(pack, w.len)].into(),
            entries,
        })
    }
    /// Make a new pack durable and reachable: pack, then an index covering it (merged
    /// with small indexes), then the index list. Objects are durable before any
    /// reference can reach them.
    fn publish_pack(&self, w: Writer) -> Result<()> {
        if w.entries.is_empty() {
            return Ok(());
        }
        let lookup = self.ensure_lookup()?;
        let mut index = self.install_pack(w)?;
        let entries = index.entries.clone();
        // Only the new index's tier can reach the merge threshold; merging may cascade.
        let mut tiers: BTreeMap<u32, Vec<Id>> = BTreeMap::new();
        for (name, n) in self.pack_index().small()? {
            tiers.entry(tier(n)).or_default().push(name);
        }
        let mut merged = BTreeSet::new();
        while (index.entries.len() as u64) < SMALL_INDEX {
            let level = tiers.entry(tier(index.entries.len() as u64)).or_default();
            if level.len() + 1 < MERGE_INDEXES {
                break;
            }
            let others = level
                .iter()
                .map(|name| read_index(&self.root, *name))
                .collect::<Result<Vec<_>>>()?;
            if !merge_into(&mut index, others, MAX_INDEX_PACKS) {
                break;
            }
            merged.extend(level.drain(..));
        }
        let bytes = encode_index(&index);
        let name = index_id(&bytes);
        tracing::debug!(
            "wrote pack {}: {} objects; index {name} covers {} objects ({} merged)",
            entries[0].1.pack,
            entries.len(),
            index.entries.len(),
            merged.len()
        );
        let dir = self.root.join("v1/packs");
        write_synced(&dir, &format!("{name}.idx"), &bytes)?;
        sync_dir(&dir)?;
        let mut list = read_list(&self.root)?;
        list.retain(|i| !merged.contains(i));
        list.insert(name);
        atomic_write(&self.root.join(INDEX_LIST), &encode_list(&list))?;
        self.pack_index()
            .update(&entries, &merged, &[(name, index.entries.len() as u64)])?;
        self.extend_lookup(lookup, &entries)?;
        // Readers holding the old list reload it when a merged index disappears.
        for old in &merged {
            remove_if_present(&pack_path(&self.root, *old, "idx"))?;
        }
        Ok(())
    }
    /// Read and validate the published set of index IDs.
    pub fn index_list(&self) -> Result<BTreeSet<Id>> {
        read_list(&self.root)
    }
    /// Read a published index file and validate its format and digest against `name`.
    pub fn pack_index_file(&self, name: Id) -> Result<PackIndex> {
        read_index(&self.root, name)
    }
    /// Packs referenced by the published indexes.
    pub fn pack_list(&self) -> Result<BTreeSet<Id>> {
        Ok(self.pack_index().packs()?.into_iter().collect())
    }
    /// Unique indexed object count and payload bytes. Caller holds the writer lock.
    /// Excludes index/database overhead and orphaned pack files.
    pub fn pack_stats(&self) -> Result<(u64, u64)> {
        if self.is_metadata() {
            return Err(invalid("not a published pack store"));
        }
        self.pack_index()
            .conn()?
            .query_row(
                "SELECT count(*), coalesce(sum(length), 0) FROM objects",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(sql)
    }
    /// Remove dead objects by rewriting packs that contain them (and consolidating
    /// many small packs), then publish a fresh index set. Unreferenced pack and idx
    /// files left by interrupted publications are deleted. The caller must hold the
    /// writer lock.
    ///
    /// Return the number of dead indexed objects and their total byte length.
    /// With `dry_run`, compute these totals without rewriting or deleting pack files.
    pub fn sweep_packs(
        &self,
        live: impl Fn(Id) -> Result<bool>,
        dry_run: bool,
    ) -> Result<(u64, u64)> {
        let index = self.pack_index();
        index.refresh(&self.root)?;
        let (mut objects, mut bytes) = (0u64, 0u64);
        let mut rewrite = BTreeSet::new();
        let mut small = vec![];
        for pack in index.packs()? {
            let (mut alive, mut live_bytes) = (0usize, 0u64);
            let entries = index.in_pack(pack)?;
            for (id, loc) in &entries {
                if live(*id)? {
                    alive += 1;
                    live_bytes += loc.length as u64;
                } else {
                    objects += 1;
                    bytes += loc.length as u64;
                }
            }
            if alive < entries.len() || live_bytes > self.config.max_pack_bytes {
                rewrite.insert(pack);
            } else if live_bytes < SMALL_PACK.min(self.config.max_pack_bytes / 2) {
                small.push(pack);
            }
        }
        if small.len() >= SMALL_PACKS || (!rewrite.is_empty() && !small.is_empty()) {
            rewrite.extend(small);
        }
        tracing::debug!(
            "gc: {objects} dead objects ({bytes} bytes); rewriting {} packs",
            rewrite.len()
        );
        if dry_run {
            return Ok((objects, bytes));
        }
        let dir = self.root.join("v1/packs");
        if !rewrite.is_empty() {
            let list = read_list(&self.root)?;
            // Locations change below; a crash before the new list forces a rebuild.
            index.invalidate()?;
            // A rewritten pack can be byte-identical to an input (same content name);
            // such packs must survive the removal of the inputs below.
            let mut created = BTreeSet::new();
            let mut writer: Option<Writer> = None;
            for pack in &rewrite {
                let file = open_nofollow(pack_path(&self.root, *pack, "pack"))?;
                for (id, loc) in index.in_pack(*pack)? {
                    if !live(id)? {
                        continue;
                    }
                    let mut b = vec![0; loc.length as usize];
                    file.read_exact_at(&mut b, loc.offset)?;
                    if writer
                        .as_ref()
                        .is_some_and(|w| w.full(b.len(), self.config.max_pack_bytes))
                    {
                        let installed = self.install_pack(writer.take().unwrap())?;
                        index.update(&installed.entries, &BTreeSet::new(), &[])?;
                        created.extend(installed.packs.into_keys());
                    }
                    let w = match &mut writer {
                        Some(w) => w,
                        None => writer.insert(Writer::new(&self.root)?),
                    };
                    if w.get(id).is_none() {
                        w.append(id, &b)?;
                    }
                }
            }
            if let Some(w) = writer.take().filter(|w| !w.entries.is_empty()) {
                let installed = self.install_pack(w)?;
                index.update(&installed.entries, &BTreeSet::new(), &[])?;
                created.extend(installed.packs.into_keys());
            }
            sync_dir(&dir)?;
            // Live rows now point at new packs; what remains is dead.
            for pack in rewrite.difference(&created) {
                index.remove_pack(*pack)?;
            }
            // Publish a fresh index set covering every remaining location.
            let mut names = BTreeSet::new();
            let mut counts = vec![];
            let mut after = None;
            loop {
                let entries = index.page(after, MAX_INDEX_ENTRIES)?;
                let Some((last, _)) = entries.last() else {
                    break;
                };
                after = Some(*last);
                let mut lengths = BTreeMap::new();
                for (_, loc) in &entries {
                    if let std::collections::btree_map::Entry::Vacant(v) = lengths.entry(loc.pack) {
                        let path = pack_path(&self.root, loc.pack, "pack");
                        v.insert(fs::symlink_metadata(path)?.len());
                    }
                }
                for index in split_by_packs(entries, &lengths, MAX_INDEX_PACKS) {
                    let n = index.entries.len() as u64;
                    let bytes = encode_index(&index);
                    let name = index_id(&bytes);
                    write_synced(&dir, &format!("{name}.idx"), &bytes)?;
                    names.insert(name);
                    counts.push((name, n));
                }
            }
            sync_dir(&dir)?;
            atomic_write(&self.root.join(INDEX_LIST), &encode_list(&names))?;
            index.update(&[], &list, &counts)?;
        }
        let lookup = self.rebuild_lookup()?;
        self.prune_lookup(lookup)?;
        // Delete packs and indexes nothing references any more.
        let packs: BTreeSet<Id> = index.packs()?.into_iter().collect();
        let names = read_list(&self.root)?;
        for e in fs::read_dir(&dir)? {
            let path = e?.path();
            let name = path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            let keep = match name.split_once('.') {
                Some((stem, "pack")) => stem.parse().is_ok_and(|id| packs.contains(&id)),
                Some((stem, "idx")) => stem.parse().is_ok_and(|id| names.contains(&id)),
                _ => false,
            };
            if !keep {
                remove_if_present(&path)?;
            }
        }
        sync_dir(&dir)?;
        Ok((objects, bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// Build a snapshot object referring to the supplied test root.
    fn snapshot(root: Id) -> Object {
        Object::Snapshot {
            root,
            params: Default::default(),
            hardlinks: false,
        }
    }
    /// Count files with the given extension in the store's pack directory.
    fn files(root: &Path, ext: &str) -> usize {
        fs::read_dir(root.join("v1/packs"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|e| e == ext)
            })
            .count()
    }
    /// Check batch publication, discarded temporary packs, and reads after lookup reconstruction.
    #[test]
    fn batches_publish_one_durable_pack_and_reads_survive_index_rebuild() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let a = batch.put_data(b"alpha").unwrap();
        let b = batch.put_data(b"beta").unwrap();
        assert_eq!(batch.put_data(b"alpha").unwrap(), a);
        assert!(batch.contains(a).unwrap() && !store.contains(a).unwrap());
        assert_eq!(batch.data(b, 4).unwrap(), b"beta");
        let root = batch.put_object(&snapshot(a)).unwrap();
        // Nothing is listed before the reference is published.
        assert!(store.index_list().unwrap().is_empty());
        batch.publish_ref(root).unwrap();
        drop(batch);
        let names = store.index_list().unwrap();
        assert_eq!(names.len(), 1);
        let index = store.pack_index_file(*names.first().unwrap()).unwrap();
        assert_eq!(index.packs.len(), 1);
        assert_eq!(index.entries.len(), 3);
        let pack = *index.packs.keys().next().unwrap();
        assert_eq!(store.latest().unwrap(), root);
        assert_eq!(store.data(a, 5).unwrap(), b"alpha");
        assert_eq!(store.object(root).unwrap(), snapshot(a));
        assert_eq!(
            fs::read_dir(t.path().join("private/tmp")).unwrap().count(),
            0
        );
        // The lookup table is derived state.
        drop(_lock);
        drop(store);
        for name in ["index.db", "index.db-wal", "index.db-shm"] {
            let _ = fs::remove_file(t.path().join("private").join(name));
        }
        let store = Store::new(t.path()).unwrap();
        assert_eq!(store.data(b, 4).unwrap(), b"beta");
        assert_eq!(store.locate(b).unwrap().map(|l| l.pack), Some(pack));
        // A standalone write is a durable one-object pack.
        let c = store.put_data(b"gamma").unwrap();
        assert_eq!(store.pack_list().unwrap().len(), 2);
        assert_eq!(store.data(c, 5).unwrap(), b"gamma");
        // Unpublished batches leave nothing behind.
        let batch = store.publication_batch().unwrap();
        let abandoned = batch.put_data(b"abandoned").unwrap();
        drop(batch);
        assert!(!store.contains(abandoned).unwrap());
        assert_eq!(
            fs::read_dir(t.path().join("private/tmp")).unwrap().count(),
            0
        );
    }
    /// Check that merging small indexes preserves the original pack files.
    #[test]
    fn small_indexes_merge_without_copying_packs() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let mut ids = vec![];
        for i in 0..(MERGE_INDEXES * MERGE_INDEXES + 3) as u32 {
            ids.push(store.put_data(&i.to_le_bytes()).unwrap());
            let names = store.index_list().unwrap();
            // At most MERGE_INDEXES - 1 indexes per tier.
            assert!(names.len() < 2 * MERGE_INDEXES, "{} indexes", names.len());
            assert_eq!(
                files(t.path(), "idx"),
                names.len(),
                "merged indexes are removed"
            );
        }
        assert_eq!(files(t.path(), "pack"), ids.len());
        // 64 single-object indexes became one tier-2 index; three remain at tier 0.
        let sizes: Vec<usize> = store
            .index_list()
            .unwrap()
            .iter()
            .map(|n| store.pack_index_file(*n).unwrap().entries.len())
            .collect();
        assert_eq!(sizes.iter().filter(|n| **n == 1).count(), 3);
        assert!(
            sizes.contains(&(MERGE_INDEXES * MERGE_INDEXES)),
            "{sizes:?}"
        );
        let covered: usize = store
            .index_list()
            .unwrap()
            .iter()
            .map(|n| store.pack_index_file(*n).unwrap().entries.len())
            .sum();
        assert_eq!(covered, ids.len());
        let reopened = Store::new(t.path()).unwrap();
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(reopened.data(*id, 4).unwrap(), (i as u32).to_le_bytes());
        }
    }
    /// Check pack-count bounds when indexes are merged or split after rewriting.
    #[test]
    fn merged_and_rewritten_indexes_respect_the_pack_limit() {
        let loc = |pack: u8, offset| Location {
            pack: Id([pack; 32]),
            offset,
            length: 1,
        };
        let single = |id: u8, pack: u8| PackIndex {
            packs: [(Id([pack; 32]), 10)].into(),
            entries: vec![(Id([id; 32]), loc(pack, 0))],
        };
        let mut index = single(1, 1);
        assert!(!merge_into(&mut index, vec![single(2, 2), single(3, 3)], 2));
        assert_eq!(
            index,
            single(1, 1),
            "a rejected merge leaves the index unchanged"
        );
        assert!(merge_into(&mut index, vec![single(2, 2), single(1, 1)], 2));
        assert_eq!(index.packs.len(), 2);
        assert_eq!(index.entries.len(), 2);
        let lengths: BTreeMap<_, _> = (1..=5).map(|p| (Id([p; 32]), 10)).collect();
        let entries: Vec<_> = (1..=5).map(|i| (Id([i; 32]), loc(i, 0))).collect();
        let split = split_by_packs(entries.clone(), &lengths, 2);
        assert_eq!(
            split.iter().map(|i| i.packs.len()).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        assert_eq!(
            split
                .into_iter()
                .flat_map(|i| i.entries)
                .collect::<Vec<_>>(),
            entries
        );
    }
    /// Check that opening a store does not rebuild lookup state under another writer's lock.
    #[test]
    fn opening_never_rebuilds_the_index_while_a_writer_holds_the_lock() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let id = store.put_data(b"kept").unwrap();
        let guard = store.writer_lock().unwrap();
        // Simulate GC mid-rewrite: the table no longer matches the published list.
        store.pack_index().invalidate().unwrap();
        let other = Store::new(t.path()).unwrap();
        assert!(other.writer_lock().is_err());
        assert_eq!(
            store
                .pack_index()
                .conn()
                .unwrap()
                .query_row("SELECT count(*) FROM indexes", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0,
            "a concurrent open left the writer's table alone"
        );
        drop(guard);
        // The next writer brings the table up to date again.
        let _guard = other.writer_lock().unwrap();
        assert_eq!(other.data(id, 4).unwrap(), b"kept");
    }
    /// Check full byte verification and fast length-only checks when reusing objects.
    #[test]
    fn verify_modes_check_existing_objects() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let id = store.put_data(b"payload").unwrap();
        // Same length, different bytes: only a full check notices.
        let loc = store.locate(id).unwrap().unwrap();
        OpenOptions::new()
            .write(true)
            .open(pack_path(t.path(), loc.pack, "pack"))
            .unwrap()
            .write_all_at(b"PAYLOAD", loc.offset)
            .unwrap();
        for batched in [false, true] {
            let full = if batched {
                store.publication_batch().unwrap()
            } else {
                store.clone()
            };
            assert!(full.put_data(b"payload").is_err());
            let fast = full.clone().with_verify(Verify::Fast);
            assert_eq!(fast.put_data(b"payload").unwrap(), id);
        }
        assert!(store.data(id, 7).is_err());
    }
    /// Check rejection of malformed index data and index lists.
    #[test]
    fn index_and_list_parsers_reject_malformed_input() {
        let pack = Id([7; 32]);
        let loc = |offset, length| Location {
            pack,
            offset,
            length,
        };
        let index = PackIndex {
            packs: [(pack, 8)].into(),
            entries: vec![(Id([1; 32]), loc(0, 5)), (Id([2; 32]), loc(5, 3))],
        };
        let good = encode_index(&index);
        assert_eq!(&good[..8], b"MSYNCIX1");
        let mut unsupported = good.clone();
        unsupported[7] = b'2';
        assert!(parse_index(&unsupported, index_id(&unsupported)).is_err());
        assert_eq!(parse_index(&good, index_id(&good)).unwrap(), index);
        assert!(parse_index(&good, Id([8; 32])).is_err());
        let truncated = &good[..good.len() - 1];
        assert!(parse_index(truncated, index_id(truncated)).is_err());
        for bad in [
            PackIndex {
                packs: [(pack, 7)].into(),
                ..index.clone()
            },
            PackIndex {
                entries: vec![index.entries[1], index.entries[0]],
                ..index.clone()
            },
            PackIndex {
                entries: vec![(Id([1; 32]), loc(0, 0))],
                ..index.clone()
            },
            PackIndex {
                packs: [(pack, u64::MAX)].into(),
                entries: vec![(Id([1; 32]), loc(u64::MAX, 1))],
            },
        ] {
            let b = encode_index(&bad);
            assert!(parse_index(&b, index_id(&b)).is_err());
        }
        let mut bad_ordinal = good.clone();
        let at = 12 + PACK_REF + 8 + 32;
        bad_ordinal[at..at + 4].copy_from_slice(&1u32.to_be_bytes());
        assert!(parse_index(&bad_ordinal, index_id(&bad_ordinal)).is_err());
        let list: BTreeSet<_> = [Id([1; 32]), Id([2; 32])].into();
        assert_eq!(parse_list(&encode_list(&list)).unwrap(), list);
        assert!(parse_list(b"").unwrap().is_empty());
        let mut reversed = format!("{}\n", Id([2; 32])).into_bytes();
        reversed.extend(format!("{}\n", Id([1; 32])).into_bytes());
        assert!(parse_list(&reversed).is_err());
        assert!(parse_list(b"not an index list").is_err());
    }
    /// Check that GC preserves a rewritten pack whose content ID matches an input pack.
    #[test]
    fn sweep_keeps_a_consolidated_pack_identical_to_its_input() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let live = batch.put_data(b"live").unwrap();
        let root = batch.put_object(&snapshot(live)).unwrap();
        batch.publish_ref(root).unwrap();
        drop(batch);
        let packs = store.pack_list().unwrap();
        store.put_data(b"dead").unwrap();
        // The fully live small pack is consolidated alone, reproducing the same name.
        let alive = |id: Id| Ok(id == live || id == root);
        assert_eq!(store.sweep_packs(alive, false).unwrap(), (1, 4));
        assert_eq!(store.pack_list().unwrap(), packs);
        assert_eq!(store.data(live, 4).unwrap(), b"live");
        assert_eq!(store.object(root).unwrap(), snapshot(live));
    }
    /// Check GC rewriting of partially live packs and removal of unreferenced files.
    #[test]
    fn sweep_rewrites_partially_dead_packs_and_removes_orphans() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _lock = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let live = batch.put_data(b"live").unwrap();
        let dead = batch.put_data(b"dead!").unwrap();
        let root = batch.put_object(&snapshot(live)).unwrap();
        batch.publish_ref(root).unwrap();
        drop(batch);
        let empty = store.put_data(b"all dead").unwrap();
        let orphan = pack_path(t.path(), Id([9; 32]), "pack");
        fs::write(&orphan, b"x").unwrap();
        assert_eq!(store.pack_list().unwrap().len(), 2);
        let alive = |id: Id| Ok(id == live || id == root);
        assert_eq!(store.sweep_packs(alive, true).unwrap(), (2, 13));
        assert_eq!(store.pack_list().unwrap().len(), 2);
        assert!(orphan.exists());
        assert_eq!(store.sweep_packs(alive, false).unwrap(), (2, 13));
        assert_eq!(store.pack_list().unwrap().len(), 1);
        assert_eq!(store.index_list().unwrap().len(), 1);
        assert!(!store.contains(dead).unwrap() && !store.contains(empty).unwrap());
        assert_eq!(store.data(live, 4).unwrap(), b"live");
        assert_eq!(store.object(root).unwrap(), snapshot(live));
        assert!(!orphan.exists());
        assert_eq!((files(t.path(), "pack"), files(t.path(), "idx")), (1, 1));
        // Nothing left to rewrite; a reopened store agrees.
        let packs = store.pack_list().unwrap();
        assert_eq!(store.sweep_packs(alive, false).unwrap(), (0, 0));
        assert_eq!(store.pack_list().unwrap(), packs);
        assert_eq!(
            Store::new(t.path()).unwrap().data(live, 4).unwrap(),
            b"live"
        );
    }
}
