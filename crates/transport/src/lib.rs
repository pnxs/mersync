use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, invalid};
use mersync_store::{Store, bounded_read, parse_ref};
use std::{io::Read, time::Duration};

pub trait Source {
    fn object(&mut self, id: Id) -> Result<Object>;
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>>;
    fn latest(&mut self) -> Result<Id>;
    fn pending(&mut self, _id: Id) -> Result<()> {
        Ok(())
    }
    fn clear_pending(&mut self, _id: Id) -> Result<()> {
        Ok(())
    }
    fn retain(&mut self, _id: Id, _content: bool) -> Result<()> {
        Ok(())
    }
    fn reused_data(&mut self) {}
}
impl Source for Store {
    fn pending(&mut self, id: Id) -> Result<()> {
        Store::pending(self, id)
    }
    fn clear_pending(&mut self, id: Id) -> Result<()> {
        Store::clear_pending(self, id)
    }
    fn retain(&mut self, id: Id, content: bool) -> Result<()> {
        Store::retain(self, id, content)
    }
    fn object(&mut self, id: Id) -> Result<Object> {
        Store::object(self, id)
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        Store::data(self, id, length)
    }
    fn latest(&mut self) -> Result<Id> {
        Store::latest(self)
    }
}
#[derive(Default, Clone, Debug, serde::Serialize)]
pub struct Metrics {
    pub requests: u64,
    pub metadata_bytes: u64,
    pub chunk_bytes: u64,
    pub objects_reused: u64,
}
enum Backend {
    Http {
        base: reqwest::Url,
        client: reqwest::blocking::Client,
    },
    File {
        root: std::path::PathBuf,
    },
}
pub struct UrlSource {
    backend: Backend,
    pub cache: Store,
    pub metrics: Metrics,
}
/// Backwards-compatible name for the URL source.
pub type HttpSource = UrlSource;
impl UrlSource {
    pub fn new(url: &str, cache: Store, allow_http: bool) -> Result<Self> {
        let mut base = reqwest::Url::parse(url).map_err(|e| invalid(e.to_string()))?;
        if base.query().is_some()
            || base.fragment().is_some()
            || !base.username().is_empty()
            || base.password().is_some()
        {
            return Err(invalid(
                "source URL must not contain query/fragment/credentials",
            ));
        }
        if base.scheme() == "file" {
            let root = base
                .to_file_path()
                .map_err(|_| invalid("file URL must specify a local absolute directory path"))?;
            let root = root.canonicalize()?;
            if !root.is_dir() || !std::fs::symlink_metadata(root.join("v1/objects"))?.is_dir() {
                return Err(invalid("file URL must point to a mersync store directory"));
            }
            return Ok(Self {
                backend: Backend::File { root },
                cache,
                metrics: Metrics::default(),
            });
        }
        if !matches!(base.scheme(), "https" | "http") || (!allow_http && base.scheme() != "https") {
            return Err(invalid(
                "source URL must be a file:// or HTTPS directory URL (or explicit --allow-http)",
            ));
        }
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        let policy = reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= 5 || (!allow_http && attempt.url().scheme() != "https") {
                attempt.error("unsafe/excessive redirect")
            } else {
                attempt.follow()
            }
        });
        let client = reqwest::blocking::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .redirect(policy)
            .build()
            .map_err(|e| invalid(e.to_string()))?;
        Ok(Self {
            backend: Backend::Http { base, client },
            cache,
            metrics: Metrics::default(),
        })
    }
    fn get(&mut self, path: &str, limit: usize, chunk: bool) -> Result<Vec<u8>> {
        if let Backend::File { root } = &self.backend {
            let path = root.join(path);
            if !std::fs::symlink_metadata(path.parent().unwrap())?.is_dir() {
                return Err(invalid("unsafe source object/ref directory"));
            }
            let b = bounded_read(&path, limit)?;
            if chunk {
                self.metrics.chunk_bytes += b.len() as u64;
            } else {
                self.metrics.metadata_bytes += b.len() as u64;
            }
            return Ok(b);
        }
        let Backend::Http { base, client } = &self.backend else {
            unreachable!()
        };
        let url = base.join(path).map_err(|e| invalid(e.to_string()))?;
        let mut last = String::new();
        for attempt in 0..4u64 {
            self.metrics.requests += 1;
            tracing::debug!(path, attempt, "fetching static object");
            let result = client
                .get(url.clone())
                .header(reqwest::header::CACHE_CONTROL, "no-cache")
                .send();
            match result {
                Ok(response) => {
                    let status = response.status();
                    if status == reqwest::StatusCode::NOT_FOUND {
                        return Err(invalid(format!("unavailable ref/object: {path} (404)")));
                    }
                    if status.is_success() {
                        if response.content_length().is_some_and(|n| n > limit as u64) {
                            return Err(invalid("HTTP object size limit"));
                        }
                        let expected = response.content_length();
                        let mut b = Vec::new();
                        let read = response.take(limit as u64 + 1).read_to_end(&mut b);
                        if chunk {
                            self.metrics.chunk_bytes += b.len() as u64
                        } else {
                            self.metrics.metadata_bytes += b.len() as u64
                        }
                        if b.len() > limit {
                            return Err(invalid("HTTP object size limit"));
                        }
                        match read {
                            Ok(_) => {
                                if expected.is_some_and(|n| n != b.len() as u64) {
                                    last = "truncated HTTP response".into();
                                } else {
                                    return Ok(b);
                                }
                            }
                            Err(e) => last = e.to_string(),
                        }
                    } else if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                        last = format!("HTTP {status}");
                    } else {
                        return Err(invalid(format!("HTTP {status}: {path}")));
                    }
                }
                Err(e) => last = e.to_string(),
            }
            if attempt < 3 {
                let jitter = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .subsec_nanos() as u64
                    % 100;
                std::thread::sleep(Duration::from_millis((100 << attempt) + jitter));
            }
        }
        Err(invalid(format!("HTTP retrieval failed: {path}: {last}")))
    }
    fn object_path(id: Id) -> String {
        let h = id.to_string();
        format!("v1/objects/{}/{}", &h[..2], &h[2..])
    }
}
impl Source for UrlSource {
    fn pending(&mut self, id: Id) -> Result<()> {
        self.cache.pending(id)
    }
    fn clear_pending(&mut self, id: Id) -> Result<()> {
        self.cache.clear_pending(id)
    }
    fn retain(&mut self, id: Id, _content: bool) -> Result<()> {
        self.cache.retain(id, false)
    }
    fn reused_data(&mut self) {
        self.metrics.objects_reused += 1;
    }
    fn object(&mut self, id: Id) -> Result<Object> {
        if self.cache.path(id).exists() {
            self.metrics.objects_reused += 1;
            return self.cache.object(id);
        }
        let b = self.get(&Self::object_path(id), MAX_METADATA, false)?;
        self.cache.import_object(id, &b)
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let b = self.get(&Self::object_path(id), length as usize, true)?;
        if b.len() as u64 != length || mersync_core::data_id(&b) != id {
            return Err(invalid("downloaded chunk digest/length mismatch"));
        }
        Ok(b)
    }
    fn latest(&mut self) -> Result<Id> {
        parse_ref(&self.get("v1/refs/latest", 65, false)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_source_caches_and_verifies_objects_without_modifying_source() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path().join("store with spaces")).unwrap();
        let data = store.put_data(b"hello").unwrap();
        let object = Object::Snapshot {
            root: data,
            params: Default::default(),
        };
        let snapshot = store.put_object(&object).unwrap();
        store.publish_ref(snapshot).unwrap();
        let cache = Store::new(t.path().join("cache")).unwrap();
        let url = reqwest::Url::from_directory_path(&store.root).unwrap();
        let mut source = UrlSource::new(url.as_str(), cache, false).unwrap();
        assert_eq!(source.latest().unwrap(), snapshot);
        assert_eq!(source.object(snapshot).unwrap(), object);
        assert_eq!(source.data(data, 5).unwrap(), b"hello");
        std::fs::remove_file(store.path(data)).unwrap();
        assert!(source.data(data, 5).is_err());
        assert!(!source.cache.path(data).exists());
        assert_eq!(source.object(snapshot).unwrap(), object);
        assert_eq!(source.metrics.requests, 0);
        assert_eq!(source.metrics.objects_reused, 1);
        source.pending(snapshot).unwrap();
        assert!(
            source
                .cache
                .root
                .join("private/pending")
                .join(snapshot.to_string())
                .exists()
        );
        assert!(!store.root.join("private/pending").exists());

        let bad = store.put_data(b"wrong").unwrap();
        std::fs::write(store.path(bad), b"other").unwrap();
        assert!(source.data(bad, 5).is_err());
        assert!(!source.cache.path(bad).exists());
        let metadata = store
            .put_object(&Object::Snapshot {
                root: bad,
                params: Default::default(),
            })
            .unwrap();
        std::fs::write(store.path(metadata), b"invalid").unwrap();
        assert!(source.object(metadata).is_err());
        assert!(!source.cache.path(metadata).exists());
    }

    #[test]
    fn file_url_validation() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
        let cache = Store::new(t.path().join("cache")).unwrap();
        let url = reqwest::Url::from_directory_path(&store.root).unwrap();
        for suffix in ["?query", "#fragment"] {
            assert!(UrlSource::new(&format!("{url}{suffix}"), cache.clone(), false).is_err());
        }
        for url in [
            "file://remote.example/store",
            "file:///does-not-exist-mersync",
            "ftp://example.org/store",
            "http://example.org/store",
        ] {
            assert!(UrlSource::new(url, cache.clone(), false).is_err());
        }
        let empty = reqwest::Url::from_directory_path(t.path()).unwrap();
        assert!(UrlSource::new(empty.as_str(), cache, false).is_err());
    }
}
