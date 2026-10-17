//! Disposable, persistent payload cache for interrupted client syncs. Kept
//! separate from metadata so successful syncs can release all payload storage.
use crate::{Id, MAX_CHUNK, Result, data_id, ensure_dir, invalid, remove_if_present, sync_dir};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::path::{Path, PathBuf};

pub struct Downloads {
    connection: Connection,
    path: PathBuf,
}
fn sql(e: rusqlite::Error) -> mersync_core::Error {
    invalid(format!("download cache: {e}"))
}
impl Downloads {
    /// The caller must hold the client state lock for the cache's lifetime.
    pub fn open(state: &Path) -> Result<Self> {
        ensure_dir(state)?;
        let path = state.join("downloads.db");
        let connection = Connection::open_with_flags(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(sql)?;
        connection.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            PRAGMA cache_size=-8192;
            CREATE TABLE IF NOT EXISTS chunks (id BLOB PRIMARY KEY CHECK(length(id)=32), bytes BLOB NOT NULL) WITHOUT ROWID;").map_err(sql)?;
        sync_dir(state)?;
        Ok(Self { connection, path })
    }
    pub fn is_empty(&self) -> Result<bool> {
        self.connection
            .query_row("SELECT NOT EXISTS(SELECT 1 FROM chunks)", [], |row| {
                row.get(0)
            })
            .map_err(sql)
    }
    /// Hash-check every reused chunk. A damaged entry is discarded and refetched.
    pub fn get(&self, id: Id, length: u64) -> Result<Option<Vec<u8>>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let bytes: Option<Vec<u8>> = self
            .connection
            .query_row(
                "SELECT bytes FROM chunks WHERE id=?1 AND length(bytes)=?2",
                params![&id.0[..], length],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql)?;
        if let Some(bytes) = bytes {
            if data_id(&bytes) == id {
                return Ok(Some(bytes));
            }
            self.connection
                .execute("DELETE FROM chunks WHERE id=?1", params![&id.0[..]])
                .map_err(sql)?;
            tracing::warn!(%id, "discarding corrupt downloaded chunk");
        }
        Ok(None)
    }
    /// Commit one verified download batch before reconstruction consumes it.
    pub fn put_many(&mut self, wanted: &[(Id, u64)], bytes: &[Vec<u8>]) -> Result<()> {
        if wanted.len() != bytes.len() {
            return Err(invalid("incomplete chunk batch"));
        }
        if wanted.is_empty() {
            return Ok(());
        }
        let transaction = self.connection.transaction().map_err(sql)?;
        {
            let mut insert = transaction
                .prepare_cached("INSERT OR REPLACE INTO chunks VALUES (?1,?2)")
                .map_err(sql)?;
            for (&(id, length), bytes) in wanted.iter().zip(bytes) {
                if length > MAX_CHUNK as u64 || bytes.len() as u64 != length || data_id(bytes) != id
                {
                    return Err(invalid("downloaded chunk digest/length mismatch"));
                }
                insert.execute(params![&id.0[..], bytes]).map_err(sql)?;
            }
        }
        transaction.commit().map_err(sql)
    }
    /// Successful installation makes this cache unnecessary. Close before unlinking.
    pub fn remove(self) -> Result<()> {
        let Self { connection, path } = self;
        connection.close().map_err(|(_, e)| sql(e))?;
        remove_if_present(&path)?;
        for suffix in ["-wal", "-shm"] {
            let mut name = path.as_os_str().to_os_string();
            name.push(suffix);
            remove_if_present(Path::new(&name))?;
        }
        sync_dir(path.parent().unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn persists_verified_batches_rejects_corruption_and_releases_disk_space() {
        let t = tempfile::tempdir().unwrap();
        let bytes = b"downloaded".to_vec();
        let id = data_id(&bytes);
        let wanted = [(id, bytes.len() as u64)];
        let mut cache = Downloads::open(t.path()).unwrap();
        cache
            .put_many(&wanted, std::slice::from_ref(&bytes))
            .unwrap();
        drop(cache);
        let mut cache = Downloads::open(t.path()).unwrap();
        assert_eq!(
            cache.get(id, bytes.len() as u64).unwrap(),
            Some(bytes.clone())
        );
        assert!(cache.put_many(&wanted, &[b"corruption".to_vec()]).is_err());
        cache
            .connection
            .execute(
                "UPDATE chunks SET bytes=?1",
                params![vec![0u8; bytes.len()]],
            )
            .unwrap();
        assert!(cache.get(id, bytes.len() as u64).unwrap().is_none());
        cache.put_many(&wanted, &[bytes]).unwrap();
        cache.remove().unwrap();
        assert!(!t.path().join("downloads.db").exists());
        assert!(!t.path().join("downloads.db-wal").exists());
    }
}
