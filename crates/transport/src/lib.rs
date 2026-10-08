use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, invalid};
use mersync_store::{Store, parse_ref};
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
pub struct HttpSource {
    base: reqwest::Url,
    client: reqwest::blocking::Client,
    pub cache: Store,
    pub metrics: Metrics,
}
impl HttpSource {
    pub fn new(url: &str, cache: Store, allow_http: bool) -> Result<Self> {
        let mut base = reqwest::Url::parse(url).map_err(|e| invalid(e.to_string()))?;
        if !matches!(base.scheme(), "https" | "http")
            || (!allow_http && base.scheme() != "https")
            || base.query().is_some()
            || base.fragment().is_some()
            || !base.username().is_empty()
            || base.password().is_some()
        {
            return Err(invalid(
                "source URL must be an HTTPS directory URL (or explicit --allow-http), without query/fragment/credentials",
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
            base,
            client,
            cache,
            metrics: Metrics::default(),
        })
    }
    fn get(&mut self, path: &str, limit: usize, chunk: bool) -> Result<Vec<u8>> {
        let url = self.base.join(path).map_err(|e| invalid(e.to_string()))?;
        let mut last = String::new();
        for attempt in 0..4u64 {
            self.metrics.requests += 1;
            tracing::debug!(path, attempt, "fetching static object");
            let result = self
                .client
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
impl Source for HttpSource {
    fn pending(&mut self, id: Id) -> Result<()> {
        self.cache.pending(id)
    }
    fn clear_pending(&mut self, id: Id) -> Result<()> {
        self.cache.clear_pending(id)
    }
    fn retain(&mut self, id: Id, content: bool) -> Result<()> {
        self.cache.retain(id, content)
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
        if self.cache.path(id).exists() {
            self.metrics.objects_reused += 1;
            return self.cache.data(id, length);
        }
        let b = self.get(&Self::object_path(id), length as usize, true)?;
        if b.len() as u64 != length || mersync_core::data_id(&b) != id {
            return Err(invalid("downloaded chunk digest/length mismatch"));
        }
        self.cache.put_data(&b)?;
        Ok(b)
    }
    fn latest(&mut self) -> Result<Id> {
        parse_ref(&self.get("v1/refs/latest", 65, false)?)
    }
}
