use super::*;
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

fn sql(e: rusqlite::Error) -> mersync_core::Error {
    invalid(format!("metadata database: {e}"))
}

impl Store {
    /// Open the client's metadata-only database and migrate a legacy cache.
    pub fn metadata(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        ensure_dir(&root)?;
        let s = Self {
            root,
            db: None,
            batch: None,
            packs: None,
            writer: None,
            verify: Verify::Full,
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
        if version > 2 {
            return Err(invalid("unsupported metadata database version"));
        }
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS objects (id BLOB PRIMARY KEY CHECK(length(id)=32), bytes BLOB NOT NULL) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS refs (kind TEXT NOT NULL, id BLOB NOT NULL CHECK(length(id)=32), PRIMARY KEY(kind,id)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS pack_indexes (id BLOB PRIMARY KEY CHECK(length(id)=32)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS pack_objects (id BLOB NOT NULL CHECK(length(id)=32), idx BLOB NOT NULL, pack BLOB NOT NULL, offset INTEGER NOT NULL, length INTEGER NOT NULL, PRIMARY KEY(id,idx)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS pack_objects_idx ON pack_objects(idx);
            CREATE INDEX IF NOT EXISTS pack_objects_range ON pack_objects(pack, offset);
            PRAGMA user_version=2;") .map_err(sql)?;
        let s = Self {
            root: s.root,
            db: Some(Arc::new(Mutex::new(conn))),
            batch: None,
            packs: None,
            writer: None,
            verify: Verify::Full,
        };
        s.migrate_cache()?;
        sync_dir(&s.root)?;
        Ok(s)
    }
    pub fn is_metadata(&self) -> bool {
        self.db.is_some()
    }
    pub fn writer_lock(&self) -> Result<File> {
        if self.db.is_none()
            && !self.root.join("metadata.db").exists()
            && (self.root.join("v1").exists() || self.root.join("v2").exists())
        {
            let guard = lock(&self.root.join("private"))?;
            if let Some(index) = &self.packs {
                index.refresh(&self.root)?;
            }
            return Ok(guard);
        }
        ensure_dir(&self.root)?;
        let f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .custom_flags(0x20000)
            .open(self.root.join("metadata.lock"))?;
        f.try_lock()
            .map_err(|e| invalid(format!("metadata lock busy: {e}")))?;
        Ok(f)
    }
    fn connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.db
            .as_ref()
            .ok_or_else(|| invalid("not a metadata database"))?
            .lock()
            .map_err(|_| invalid("metadata database lock poisoned"))
    }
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
    pub fn contains(&self, id: Id) -> Result<bool> {
        if self.packs.is_some() {
            return self.pack_contains(id);
        }
        if self.db.is_none() {
            return Ok(self.pending_contains(id)? || self.path(id).exists());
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
        rows.map(|r| Self::blob_id(r.map_err(sql)?)).collect()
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
            self.forget_index(Self::blob_id(name)?)?;
        }
        Ok(())
    }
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
                    pack: Self::blob_id(pack)?,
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
            Ok((Self::blob_id(id)?, offset, length))
        })
        .collect()
    }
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
    pub fn metadata_refs(&self, kind: &str) -> Result<Vec<Id>> {
        let c = self.connection()?;
        let mut stmt = c
            .prepare("SELECT id FROM refs WHERE kind=?1")
            .map_err(sql)?;
        let rows = stmt
            .query_map([kind], |r| r.get::<_, Vec<u8>>(0))
            .map_err(sql)?;
        rows.map(|r| Self::blob_id(r.map_err(sql)?)).collect()
    }
    fn blob_id(b: Vec<u8>) -> Result<Id> {
        Ok(Id(b
            .try_into()
            .map_err(|_| invalid("invalid database object ID"))?))
    }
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
            Ok((Self::blob_id(id)?, len))
        })
        .collect()
    }
    pub fn prune_metadata(&self, live: &BTreeSet<Id>) -> Result<()> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        {
            let mut stmt = tx.prepare("SELECT id FROM objects").map_err(sql)?;
            let ids = stmt
                .query_map([], |r| r.get::<_, Vec<u8>>(0))
                .map_err(sql)?
                .map(|r| Self::blob_id(r.map_err(sql)?))
                .collect::<Result<Vec<_>>>()?;
            for id in ids {
                if !live.contains(&id) {
                    tx.execute("DELETE FROM objects WHERE id=?1", params![&id.0[..]])
                        .map_err(sql)?;
                }
            }
        }
        tx.commit().map_err(sql)?;
        c.execute_batch("VACUUM;").map_err(sql)?;
        Ok(())
    }
    fn migrate_cache(&self) -> Result<()> {
        let legacy = self.root.join("cache");
        if !legacy.exists() {
            return Ok(());
        }
        if !fs::symlink_metadata(&legacy)?.is_dir() {
            return Err(invalid("unsafe legacy cache"));
        }
        let _guard = lock(&legacy.join("private"))?;
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(sql)?;
        let objects = legacy.join("v1/objects");
        if objects.exists() {
            if !fs::symlink_metadata(&objects)?.is_dir() {
                return Err(invalid("unsafe legacy objects"));
            }
            for prefix in fs::read_dir(&objects)? {
                let prefix = prefix?;
                if !prefix.file_type()?.is_dir() {
                    return Err(invalid("unsafe legacy object prefix"));
                }
                for entry in fs::read_dir(prefix.path())? {
                    let entry = entry?;
                    let id: Id = format!(
                        "{}{}",
                        prefix.file_name().to_string_lossy(),
                        entry.file_name().to_string_lossy()
                    )
                    .parse()?;
                    let bytes = bounded_read(&entry.path(), MAX_CHUNK.max(MAX_METADATA))?;
                    if Object::decode(&bytes, id).is_err() {
                        if data_id(&bytes) == id {
                            continue;
                        }
                        return Err(invalid("corrupt legacy cache object"));
                    }
                    let old: Option<Vec<u8>> = tx
                        .query_row(
                            "SELECT bytes FROM objects WHERE id=?1",
                            params![&id.0[..]],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(sql)?;
                    if old.as_ref().is_some_and(|old| old != &bytes) {
                        return Err(invalid("existing database object corruption"));
                    }
                    tx.execute(
                        "INSERT OR IGNORE INTO objects VALUES (?1,?2)",
                        params![&id.0[..], bytes],
                    )
                    .map_err(sql)?;
                }
            }
        }
        for (dir, kind) in [
            ("retained", "retained"),
            ("import-roots", "retained"),
            ("pending", "pending"),
        ] {
            let path = legacy.join("private").join(dir);
            if path.exists() {
                if !fs::symlink_metadata(&path)?.is_dir() {
                    return Err(invalid("unsafe legacy references"));
                }
                for entry in fs::read_dir(path)? {
                    let id = parse_ref(&bounded_read(&entry?.path(), 65)?)?;
                    tx.execute(
                        "INSERT OR IGNORE INTO refs VALUES (?1,?2)",
                        params![kind, &id.0[..]],
                    )
                    .map_err(sql)?;
                }
            }
        }
        tx.commit().map_err(sql)?;
        // The durable transaction precedes removal; interrupted migrations can safely repeat.
        fs::remove_dir_all(&legacy)?;
        sync_dir(&self.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot() -> Object {
        Object::Snapshot {
            root: Id([1; 32]),
            params: Default::default(),
            hardlinks: false,
        }
    }
    #[test]
    fn metadata_is_persistent_verified_and_excludes_content() {
        let t = tempfile::tempdir().unwrap();
        let s = Store::metadata(t.path()).unwrap();
        let id = s.put_object(&snapshot()).unwrap();
        s.pending(id).unwrap();
        s.retain(id, false).unwrap();
        assert!(s.put_data(b"payload").is_err());
        assert!(
            s.import_object(Id([2; 32]), &snapshot().encode().unwrap())
                .is_err()
        );
        assert_eq!(s.metadata_objects().unwrap().len(), 1);
        assert!(!s.root.join("v1").exists());
        let guard = s.writer_lock().unwrap();
        assert!(s.writer_lock().is_err());
        drop(guard);
        drop(s);
        let s = Store::new(t.path()).unwrap();
        assert_eq!(s.object(id).unwrap(), snapshot());
        assert_eq!(s.metadata_refs("pending").unwrap(), vec![id]);
        assert_eq!(s.metadata_refs("retained").unwrap(), vec![id]);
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
    #[test]
    fn migration_preserves_references_and_is_restartable() {
        let t = tempfile::tempdir().unwrap();
        let old = Store::new(t.path().join("cache")).unwrap();
        let id = old.put_object(&snapshot()).unwrap();
        old.pending(id).unwrap();
        old.retain(id, true).unwrap();
        let chunk = old.put_data(b"payload").unwrap();
        // A failed migration must leave both the old cache and an empty transaction.
        let original = fs::read(old.path(id)).unwrap();
        fs::write(old.path(id), b"broken").unwrap();
        assert!(Store::metadata(t.path()).is_err());
        assert!(old.path(id).is_file());
        fs::write(old.path(id), original).unwrap();
        let s = Store::metadata(t.path()).unwrap();
        assert!(!old.root.exists());
        assert_eq!(s.object(id).unwrap(), snapshot());
        assert!(!s.contains(chunk).unwrap());
        assert_eq!(s.metadata_refs("pending").unwrap(), vec![id]);
        assert_eq!(s.metadata_refs("retained").unwrap(), vec![id]);
        s.clear_pending(id).unwrap();
        let orphan = s
            .put_object(&Object::Snapshot {
                root: Id([3; 32]),
                params: Default::default(),
                hardlinks: false,
            })
            .unwrap();
        s.prune_metadata(&[id].into_iter().collect()).unwrap();
        assert!(!s.contains(orphan).unwrap());
        assert_eq!(s.object(id).unwrap(), snapshot());
        drop(s);
        assert_eq!(
            Store::metadata(t.path())
                .unwrap()
                .metadata_objects()
                .unwrap()
                .len(),
            1
        );
    }
}
