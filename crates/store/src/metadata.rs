use super::*;
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

impl Store {
    /// Open the client's metadata-only database.
    pub fn metadata(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        ensure_dir(&root)?;
        let s = Self {
            root,
            db: None,
            packs: None,
            writer: None,
            verify: Verify::Full,
            config: StoreConfig::default(),
        };
        let _guard = s.writer_lock()?;
        let path = s.root.join("metadata.db");
        if path.exists() && !fs::symlink_metadata(&path)?.is_file() {
            return Err(invalid("metadata database is not a regular file"));
        }
        let conn = Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::default() | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sql)?;
        let version: u32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(sql)?;
        if version > 1 {
            return Err(invalid("unsupported metadata database version"));
        }
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS objects (id BLOB PRIMARY KEY CHECK(length(id)=32), bytes BLOB NOT NULL) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS refs (kind TEXT NOT NULL, id BLOB NOT NULL CHECK(length(id)=32), PRIMARY KEY(kind,id)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS pack_indexes (id BLOB PRIMARY KEY CHECK(length(id)=32)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS pack_objects (id BLOB NOT NULL CHECK(length(id)=32), idx BLOB NOT NULL, pack BLOB NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, PRIMARY KEY(id,idx)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS pack_objects_idx ON pack_objects(idx);
            CREATE INDEX IF NOT EXISTS pack_objects_range ON pack_objects(pack, offset);
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value INTEGER NOT NULL) WITHOUT ROWID;
            PRAGMA user_version=1;") .map_err(sql)?;
        let s = Self {
            root: s.root,
            db: Some(Arc::new(Mutex::new(conn))),
            packs: None,
            writer: None,
            verify: Verify::Full,
            config: StoreConfig::default(),
        };
        sync_dir(&s.root)?;
        Ok(s)
    }

    /// Return whether this store uses the client metadata-cache backend.
    pub fn is_metadata(&self) -> bool {
        self.db.is_some()
    }

    /// Serialize writers and GC. On a store this also brings the derived pack lookup
    /// table up to date, which is only safe while no other writer runs.
    pub fn writer_lock(&self) -> Result<File> {
        if let Some(index) = &self.packs {
            let guard = lock(&self.root.join("private"))?;
            index.refresh(&self.root)?;
            return Ok(guard);
        }
        ensure_dir(&self.root)?;
        lock_file(&self.root.join("metadata.lock"))
    }

    /// Lock the metadata database connection, failing for another backend or a poisoned lock.
    fn connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.db
            .as_ref()
            .ok_or_else(|| invalid("not a metadata database"))?
            .lock()
            .map_err(|_| invalid("metadata database lock poisoned"))
    }

    /// Read cached metadata bytes, failing if the object is absent or exceeds `limit`.
    /// Digest and encoding verification are left to the caller.
    pub(super) fn db_read(&self, id: Id, limit: usize) -> Result<Vec<u8>> {
        let c = self.connection()?;
        let b: Vec<u8> = c
            .query_row(
                "SELECT bytes FROM objects WHERE id=?1 AND length(bytes)<=?2",
                params![&id.0[..], limit as u64],
                |r| r.get(0),
            )
            .map_err(sql)?;
        if b.len() > limit {
            return Err(invalid("object size limit"));
        }
        Ok(b)
    }
    /// Validate and cache metadata bytes under `id`.
    /// Reject an existing object whose bytes differ, regardless of the store verification mode.
    pub(super) fn db_put(&self, id: Id, b: &[u8]) -> Result<()> {
        Object::decode(b, id)?;
        let c = self.connection()?;
        let old: Option<Vec<u8>> = c
            .query_row(
                "SELECT bytes FROM objects WHERE id=?1",
                params![&id.0[..]],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql)?;
        if let Some(old) = old {
            if old != b {
                return Err(invalid("existing object corruption"));
            }
        } else {
            c.execute("INSERT INTO objects VALUES (?1,?2)", params![&id.0[..], b])
                .map_err(sql)?;
        }
        Ok(())
    }
    /// Drop a cached metadata object, e.g. one that failed verification.
    pub fn forget_object(&self, id: Id) -> Result<()> {
        self.connection()?
            .execute("DELETE FROM objects WHERE id=?1", params![&id.0[..]])
            .map_err(sql)?;
        Ok(())
    }
    /// Check whether an object is stored, including an unpublished pack batch.
    /// Cached remote pack locations alone do not count as stored metadata.
    pub fn contains(&self, id: Id) -> Result<bool> {
        if self.packs.is_some() {
            return self.pack_contains(id);
        }
        self.connection()?
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM objects WHERE id=?1)",
                params![&id.0[..]],
                |r| r.get(0),
            )
            .map_err(sql)
    }
    /// Indexes of a v2 source whose locations are cached.
    pub fn known_indexes(&self) -> Result<BTreeSet<Id>> {
        let c = self.connection()?;
        let mut stmt = c.prepare("SELECT id FROM pack_indexes").map_err(sql)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, Vec<u8>>(0))
            .map_err(sql)?;
        rows.map(|r| blob_id(r.map_err(sql)?)).collect()
    }
    /// Switch lookup generations atomically, dropping obsolete cached locations.
    /// Immutable metadata objects remain useful across generations.
    pub fn use_lookup_root(&self, root: Option<Id>) -> Result<()> {
        if self.metadata_refs("lookup")? == root.into_iter().collect::<Vec<_>>() {
            return Ok(());
        }
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        tx.execute_batch("DELETE FROM pack_objects; DELETE FROM pack_indexes; DELETE FROM refs WHERE kind='lookup';").map_err(sql)?;
        if let Some(id) = root {
            tx.execute("INSERT INTO refs VALUES ('lookup', ?1)", params![&id.0[..]])
                .map_err(sql)?;
        }
        tx.commit().map_err(sql)
    }
    /// Cache a validated index of a v2 source.
    pub fn add_index(&self, name: Id, index: &PackIndex) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        {
            let mut stmt = tx
                .prepare("INSERT OR REPLACE INTO pack_objects VALUES (?1,?2,?3,?4,?5)")
                .map_err(sql)?;
            for (id, loc) in &index.entries {
                stmt.execute(params![
                    &id.0[..],
                    &name.0[..],
                    &loc.pack.0[..],
                    loc.offset,
                    loc.length
                ])
                .map_err(sql)?;
            }
        }
        tx.execute(
            "INSERT OR IGNORE INTO pack_indexes VALUES (?1)",
            params![&name.0[..]],
        )
        .map_err(sql)?;
        tx.commit().map_err(sql)
    }
    /// Atomically remove a cached remote index and all locations recorded by it.
    pub fn forget_index(&self, name: Id) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        tx.execute(
            "DELETE FROM pack_objects WHERE idx=?1",
            params![&name.0[..]],
        )
        .map_err(sql)?;
        tx.execute("DELETE FROM pack_indexes WHERE id=?1", params![&name.0[..]])
            .map_err(sql)?;
        tx.commit().map_err(sql)
    }
    /// Forget every index naming `pack`, e.g. after the server removed it.
    pub fn forget_pack(&self, pack: Id) -> Result<()> {
        let names: Vec<Vec<u8>> = {
            let c = self.connection()?;
            let mut stmt = c
                .prepare("SELECT DISTINCT idx FROM pack_objects WHERE pack=?1")
                .map_err(sql)?;
            stmt.query_map([&pack.0[..]], |r| r.get(0))
                .map_err(sql)?
                .collect::<rusqlite::Result<_>>()
                .map_err(sql)?
        };
        for name in names {
            self.forget_index(blob_id(name)?)?;
        }
        Ok(())
    }
    /// Return one cached remote pack location for `id`, or `None` if none is known.
    pub fn pack_location(&self, id: Id) -> Result<Option<Location>> {
        self.connection()?
            .query_row(
                "SELECT pack, offset, length FROM pack_objects WHERE id=?1 LIMIT 1",
                params![&id.0[..]],
                |r| {
                    Ok((
                        r.get::<_, Vec<u8>>(0)?,
                        r.get::<_, u64>(1)?,
                        r.get::<_, u32>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(sql)?
            .map(|(pack, offset, length)| {
                Ok(Location {
                    pack: blob_id(pack)?,
                    offset,
                    length,
                })
            })
            .transpose()
    }
    /// Cached objects lying entirely inside `[start, end)` of `pack`.
    pub fn pack_range(&self, pack: Id, start: u64, end: u64) -> Result<Vec<(Id, u64, u32)>> {
        let c = self.connection()?;
        let mut stmt = c
            .prepare(
                "SELECT DISTINCT id, offset, length FROM pack_objects
                 WHERE pack=?1 AND offset>=?2 AND offset<?3 AND offset+length<=?3",
            )
            .map_err(sql)?;
        stmt.query_map(params![&pack.0[..], start, end], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, u64>(1)?,
                r.get::<_, u32>(2)?,
            ))
        })
        .map_err(sql)?
        .map(|r| {
            let (id, offset, length) = r.map_err(sql)?;
            Ok((blob_id(id)?, offset, length))
        })
        .collect()
    }
    /// Add or remove a metadata-cache reference of `kind` without changing other references.
    pub(super) fn db_ref(&self, kind: &str, id: Id, add: bool) -> Result<()> {
        let c = self.connection()?;
        let query = if add {
            "INSERT OR IGNORE INTO refs VALUES (?1,?2)"
        } else {
            "DELETE FROM refs WHERE kind=?1 AND id=?2"
        };
        c.execute(query, params![kind, &id.0[..]]).map_err(sql)?;
        Ok(())
    }
    /// Number of cached metadata objects.
    pub fn object_count(&self) -> Result<u64> {
        self.connection()?
            .query_row("SELECT count(*) FROM objects", [], |r| r.get(0))
            .map_err(sql)
    }
    /// Read an unsigned integer setting from the metadata cache, or `None` if absent.
    pub fn setting(&self, key: &str) -> Result<Option<u64>> {
        self.connection()?
            .query_row("SELECT value FROM settings WHERE key=?1", [key], |r| {
                r.get(0)
            })
            .optional()
            .map_err(sql)
    }
    /// Insert or replace an unsigned integer setting in the metadata cache.
    pub fn set_setting(&self, key: &str, value: u64) -> Result<()> {
        self.connection()?
            .execute(
                "INSERT OR REPLACE INTO settings VALUES (?1,?2)",
                params![key, value],
            )
            .map_err(sql)?;
        Ok(())
    }
    /// Atomically replace every metadata-cache reference of `kind` with `id`.
    pub(super) fn replace_refs(&self, kind: &str, id: Id) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        tx.execute("DELETE FROM refs WHERE kind=?1", params![kind])
            .map_err(sql)?;
        tx.execute("INSERT INTO refs VALUES (?1,?2)", params![kind, &id.0[..]])
            .map_err(sql)?;
        tx.commit().map_err(sql)
    }
    /// List snapshot IDs recorded under the given metadata-cache reference kind.
    pub fn metadata_refs(&self, kind: &str) -> Result<Vec<Id>> {
        let c = self.connection()?;
        let mut stmt = c
            .prepare("SELECT id FROM refs WHERE kind=?1")
            .map_err(sql)?;
        let rows = stmt
            .query_map([kind], |r| r.get::<_, Vec<u8>>(0))
            .map_err(sql)?;
        rows.map(|r| blob_id(r.map_err(sql)?)).collect()
    }
    /// List cached metadata object IDs and their encoded byte lengths.
    pub fn metadata_objects(&self) -> Result<Vec<(Id, u64)>> {
        let c = self.connection()?;
        let mut stmt = c
            .prepare("SELECT id,length(bytes) FROM objects")
            .map_err(sql)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, u64>(1)?)))
            .map_err(sql)?;
        rows.map(|r| {
            let (id, len) = r.map_err(sql)?;
            Ok((blob_id(id)?, len))
        })
        .collect()
    }
    /// Delete cached metadata objects outside `live` in one transaction.
    /// The caller supplies the complete live set; references and pack locations are preserved.
    pub fn prune_metadata(&self, live: &BTreeSet<Id>) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        {
            let mut stmt = tx.prepare("SELECT id FROM objects").map_err(sql)?;
            let ids = stmt
                .query_map([], |r| r.get::<_, Vec<u8>>(0))
                .map_err(sql)?
                .map(|r| blob_id(r.map_err(sql)?))
                .collect::<Result<Vec<_>>>()?;
            for id in ids {
                if !live.contains(&id) {
                    tx.execute("DELETE FROM objects WHERE id=?1", params![&id.0[..]])
                        .map_err(sql)?;
                }
            }
        }
        tx.commit().map_err(sql)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// Build a minimal snapshot object for metadata-cache tests.
    fn snapshot() -> Object {
        Object::Snapshot {
            root: Id([1; 32]),
            params: Default::default(),
            hardlinks: false,
        }
    }
    /// Check metadata persistence, root replacement, locking, and rejection of content and corruption.
    #[test]
    fn metadata_is_persistent_verified_and_excludes_content() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::metadata(t.path()).unwrap();
        let id = s.put_object(&snapshot()).unwrap();
        s.pending(id).unwrap();
        s.set_root(Root::Installed, id).unwrap();
        assert!(s.put_data(b"payload").is_err());
        assert!(
            s.import_object(Id([2; 32]), &snapshot().encode().unwrap())
                .is_err()
        );
        assert_eq!(s.metadata_objects().unwrap().len(), 1);
        assert!(!s.root.join("v2").exists());
        let guard = s.writer_lock().unwrap();
        assert!(s.writer_lock().is_err());
        drop(guard);
        drop(s);
        assert!(Store::new(t.path()).is_err(), "a cache is not a store");
        let s = Store::metadata(t.path()).unwrap();
        assert_eq!(s.object(id).unwrap(), snapshot());
        assert_eq!(s.metadata_refs("pending").unwrap(), vec![id]);
        assert_eq!(s.retained().unwrap(), vec![id]);
        // A newer installed snapshot replaces the old root.
        let newer = s
            .put_object(&Object::Snapshot {
                root: Id([2; 32]),
                params: Default::default(),
                hardlinks: false,
            })
            .unwrap();
        s.set_root(Root::Installed, newer).unwrap();
        assert_eq!(s.retained().unwrap(), vec![newer]);
        s.set_root(Root::Installed, id).unwrap();
        assert!(s.retain(id).is_err());
        s.clear_pending(id).unwrap();
        assert!(s.metadata_refs("pending").unwrap().is_empty());
        s.connection()
            .unwrap()
            .execute(
                "UPDATE objects SET bytes=?1 WHERE id=?2",
                params![b"corrupt".as_slice(), &id.0[..]],
            )
            .unwrap();
        assert!(s.object(id).is_err());
        assert!(s.put_object(&snapshot()).is_err());
    }
}
