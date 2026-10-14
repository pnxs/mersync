use crate::{Store, Verify, atomic_write, bounded_read};
use mersync_core::{MAX_METADATA, OrInvalid, Params, Result, invalid};
use std::path::Path;

pub const STORE_CONFIG: &str = "private/config.json";

/// Local publisher defaults. Clients use the parameters recorded in each snapshot.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StoreConfig {
    pub version: u32,
    pub min_chunk: u64,
    pub max_chunk: u64,
    pub mask_bits: u64,
    pub max_pack_bytes: u64,
    pub timestamps: bool,
    pub max_depth: Option<usize>,
    pub verify_existing: Verify,
}
impl Default for StoreConfig {
    fn default() -> Self {
        let params = Params::default();
        Self {
            version: 1,
            min_chunk: params.min,
            max_chunk: params.max,
            mask_bits: params.mask_bits,
            max_pack_bytes: crate::pack::MAX_PACK_BYTES,
            timestamps: false,
            max_depth: None,
            verify_existing: Verify::Full,
        }
    }
}
impl StoreConfig {
    pub fn params(&self) -> Params {
        Params {
            version: 1,
            min: self.min_chunk,
            max: self.max_chunk,
            mask_bits: self.mask_bits,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(invalid("unsupported store config version"));
        }
        self.params().validate()?;
        if !(MAX_METADATA as u64..=crate::pack::MAX_PACK_BYTES).contains(&self.max_pack_bytes) {
            return Err(invalid("max pack size must be between 8 MiB and 1 GiB"));
        }
        if self.max_depth == Some(0) {
            return Err(invalid("max depth must be at least 1"));
        }
        Ok(())
    }
    pub(crate) fn load(root: &Path) -> Result<Self> {
        let config = match bounded_read(&root.join(STORE_CONFIG), 16384) {
            Ok(bytes) => serde_json::from_slice(&bytes).or_invalid()?,
            Err(mersync_core::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                Self::default()
            }
            Err(e) => return Err(e),
        };
        config.validate()?;
        Ok(config)
    }
}
impl Store {
    /// Defaults loaded when the local store is opened.
    pub fn config(&self) -> &StoreConfig {
        &self.config
    }

    /// Apply defaults to this handle for one operation without changing the file.
    pub fn with_config(mut self, config: StoreConfig) -> Result<Self> {
        config.validate()?;
        self.verify = config.verify_existing;
        self.config = config;
        Ok(self)
    }

    /// Persist defaults atomically. Caller holds the writer lock.
    pub fn save_config(&mut self, config: StoreConfig) -> Result<()> {
        if self.is_metadata() {
            return Err(invalid("not a published store"));
        }
        config.validate()?;
        atomic_write(
            &self.root.join(STORE_CONFIG),
            &serde_json::to_vec_pretty(&config).or_invalid()?,
        )?;
        self.verify = config.verify_existing;
        self.config = config;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_pack_limit_applies_to_publication_and_gc() {
        let t = tempfile::tempdir().unwrap();
        let mut store = Store::new(t.path()).unwrap();
        assert_eq!(store.config(), &StoreConfig::default());
        {
            let _guard = store.writer_lock().unwrap();
            store
                .save_config(StoreConfig {
                    max_pack_bytes: 8 << 20,
                    ..Default::default()
                })
                .unwrap();
        }
        let store = Store::open(t.path()).unwrap();
        assert_eq!(store.config().max_pack_bytes, 8 << 20);
        let _guard = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let mut ids = vec![];
        for n in 0..10u8 {
            ids.push(batch.put_data(&vec![n; 1 << 20]).unwrap());
        }
        batch.flush_publication().unwrap();
        assert_eq!(store.pack_list().unwrap().len(), 2);
        let bounded = || {
            for id in store.pack_list().unwrap() {
                assert!(
                    std::fs::metadata(store.root.join(crate::pack_url(id, "pack")))
                        .unwrap()
                        .len()
                        <= 8 << 20
                );
            }
        };
        bounded();
        // Duplicate publication must reuse every object and create no new packs.
        let packs = store.pack_list().unwrap();
        for n in 0..10u8 {
            assert_eq!(batch.put_data(&vec![n; 1 << 20]).unwrap(), ids[n as usize]);
        }
        batch.flush_publication().unwrap();
        assert_eq!(store.pack_list().unwrap(), packs);
        // Partially dead packs trigger compaction, which must also obey the cap.
        store.sweep_packs(|id| Ok(id != ids[0]), false).unwrap();
        bounded();
        for (n, id) in ids.iter().enumerate().skip(1) {
            assert_eq!(store.data(*id, 1 << 20).unwrap(), vec![n as u8; 1 << 20]);
        }
    }
    #[test]
    fn gc_splits_existing_packs_after_lowering_the_limit() {
        let t = tempfile::tempdir().unwrap();
        let mut store = Store::new(t.path()).unwrap();
        let _guard = store.writer_lock().unwrap();
        let batch = store.publication_batch().unwrap();
        let mut ids = vec![];
        for n in 0..9u8 {
            ids.push(batch.put_data(&vec![n; 1 << 20]).unwrap());
        }
        batch.flush_publication().unwrap();
        assert_eq!(store.pack_list().unwrap().len(), 1);
        store
            .save_config(StoreConfig {
                max_pack_bytes: 8 << 20,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(store.sweep_packs(|_| Ok(true), true).unwrap(), (0, 0));
        assert_eq!(store.pack_list().unwrap().len(), 1);
        assert_eq!(store.sweep_packs(|_| Ok(true), false).unwrap(), (0, 0));
        assert_eq!(store.pack_list().unwrap().len(), 2);
        for pack in store.pack_list().unwrap() {
            assert!(
                std::fs::metadata(store.root.join(crate::pack_url(pack, "pack")))
                    .unwrap()
                    .len()
                    <= 8 << 20
            );
        }
        for (n, id) in ids.iter().enumerate() {
            assert_eq!(store.data(*id, 1 << 20).unwrap(), vec![n as u8; 1 << 20]);
        }
    }

    #[test]
    fn invalid_config_fails_on_open_and_legacy_defaults_remain_available() {
        let t = tempfile::tempdir().unwrap();
        Store::new(t.path()).unwrap();
        for bad in [
            r#"{"min_chunk":0}"#,
            r#"{"unknown":true}"#,
            r#"{"max_pack_bytes":1}"#,
            r#"{"max_depth":0}"#,
            "not json",
        ] {
            std::fs::write(t.path().join(STORE_CONFIG), bad).unwrap();
            assert!(Store::open(t.path()).is_err(), "{bad}");
        }
        std::fs::remove_file(t.path().join(STORE_CONFIG)).unwrap();
        assert_eq!(
            Store::open(t.path()).unwrap().config(),
            &StoreConfig::default()
        );
    }
}
