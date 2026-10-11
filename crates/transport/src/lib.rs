use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, Result, data_id, invalid};
use mersync_store::{
    INDEX_LIST, Location, MAX_INDEX_BYTES, MAX_INDEX_LIST_BYTES, Store, bounded_read, pack_url,
    parse_index, parse_list, parse_ref,
};
use std::{
    collections::{BTreeMap, VecDeque},
    io::Read,
    os::unix::fs::FileExt,
    time::Duration,
};

pub trait Source {
    fn object(&mut self, id: Id) -> Result<Object>;
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>>;
    /// Fetch several verified chunks, in request order. Sources may coalesce requests.
    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        wanted.iter().map(|&(id, n)| self.data(id, n)).collect()
    }
    fn latest(&mut self) -> Result<Id>;
    /// Hint that these objects will be requested soon; sources may fetch them together.
    fn prefetch(&mut self, _ids: &[Id]) {}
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
    /// Coalesced speculative ranges (v2): objects of either kind requested together.
    pub prefetch_bytes: u64,
    pub objects_reused: u64,
}
impl Metrics {
    fn add(&mut self, bytes: usize, class: Class) {
        *match class {
            Class::Metadata => &mut self.metadata_bytes,
            Class::Chunk => &mut self.chunk_bytes,
            Class::Prefetch => &mut self.prefetch_bytes,
        } += bytes as u64;
    }
}
/// What a response is counted as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Metadata,
    Chunk,
    Prefetch,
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    V1,
    V2,
}
/// Chunks this close together in one pack are fetched with a single range request.
const RANGE_GAP: u64 = 16 * 1024;
/// Upper bound on the bytes of one coalesced range request.
const MAX_RANGE: u64 = 16 * 1024 * 1024;
/// Index list reloads per run; a miss after these is a missing object.
const MAX_REFRESHES: u32 = 3;
/// Bytes of not-yet-verified objects kept from coalesced range responses.
const STASH_BYTES: usize = 64 * 1024 * 1024;
/// Objects that arrived inside a range response but were not requested yet. They are
/// verified like any download when they are used; the oldest are dropped first.
#[derive(Default)]
struct Stash {
    objects: BTreeMap<Id, Vec<u8>>,
    order: VecDeque<Id>,
    bytes: usize,
}
impl Stash {
    fn insert(&mut self, id: Id, b: Vec<u8>) {
        if self.objects.contains_key(&id) || b.len() > STASH_BYTES {
            return;
        }
        self.bytes += b.len();
        self.objects.insert(id, b);
        self.order.push_back(id);
        while self.bytes > STASH_BYTES {
            let old = self.order.pop_front().unwrap();
            if let Some(b) = self.objects.remove(&old) {
                self.bytes -= b.len();
            }
        }
    }
    fn take(&mut self, id: Id) -> Option<Vec<u8>> {
        let b = self.objects.remove(&id)?;
        self.bytes -= b.len();
        Some(b)
    }
}
/// One coalesced range request: pack, byte range, and the located objects inside.
type Run = (Id, u64, u64, Vec<(Location, usize)>);
pub struct UrlSource {
    backend: Backend,
    layout: Option<Layout>,
    refreshes: u32,
    stash: Stash,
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
            let is_dir = |p: &str| {
                std::fs::symlink_metadata(root.join(p)).is_ok_and(|m| m.file_type().is_dir())
            };
            let layout = if is_dir("v2/refs") && is_dir("v2/packs") {
                Layout::V2
            } else if is_dir("v1/objects") {
                Layout::V1
            } else {
                return Err(invalid("file URL must point to a mersync store directory"));
            };
            return Ok(Self {
                backend: Backend::File { root },
                layout: Some(layout),
                refreshes: 0,
                stash: Stash::default(),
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
            layout: None,
            refreshes: 0,
            stash: Stash::default(),
            cache,
            metrics: Metrics::default(),
        })
    }
    fn get(&mut self, path: &str, limit: usize, class: Class) -> Result<Vec<u8>> {
        self.fetch(path, limit, None, class)?
            .ok_or_else(|| invalid(format!("unavailable ref/object: {path} (404)")))
    }
    /// GET a whole file, or exactly `range = (offset, length)` of it. `None` means 404.
    fn fetch(
        &mut self,
        path: &str,
        limit: usize,
        range: Option<(u64, u64)>,
        class: Class,
    ) -> Result<Option<Vec<u8>>> {
        if range.is_some_and(|(_, n)| n > limit as u64) {
            return Err(invalid("oversized source range"));
        }
        if let Backend::File { root } = &self.backend {
            let path = root.join(path);
            if !std::fs::symlink_metadata(path.parent().unwrap())?.is_dir() {
                return Err(invalid("unsafe source object/ref directory"));
            }
            let b = match range {
                None => match bounded_read(&path, limit) {
                    Err(mersync_core::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(None);
                    }
                    r => r?,
                },
                Some((offset, length)) => {
                    use std::os::unix::fs::OpenOptionsExt;
                    let file = match std::fs::OpenOptions::new()
                        .read(true)
                        .custom_flags(0x20000)
                        .open(&path)
                    {
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                        f => f?,
                    };
                    if !file.metadata()?.is_file() {
                        return Err(invalid("source pack is not a regular file"));
                    }
                    let mut b = vec![0; length as usize];
                    file.read_exact_at(&mut b, offset)?;
                    b
                }
            };
            self.metrics.add(b.len(), class);
            return Ok(Some(b));
        }
        let Backend::Http { base, client } = &self.backend else {
            unreachable!()
        };
        let url = base.join(path).map_err(|e| invalid(e.to_string()))?;
        let limit = range.map_or(limit as u64, |(_, n)| n);
        let mut last = String::new();
        for attempt in 0..4u64 {
            self.metrics.requests += 1;
            tracing::debug!(path, attempt, ?range, "fetching static file");
            let mut request = client
                .get(url.clone())
                .header(reqwest::header::CACHE_CONTROL, "no-cache");
            if let Some((offset, length)) = range {
                if length == 0 {
                    return Ok(Some(vec![]));
                }
                request = request.header(
                    reqwest::header::RANGE,
                    format!("bytes={offset}-{}", offset + length - 1),
                );
            }
            match request.send() {
                Ok(response) => {
                    let status = response.status();
                    if status == reqwest::StatusCode::NOT_FOUND {
                        return Ok(None);
                    }
                    if range.is_some() && status == reqwest::StatusCode::OK {
                        return Err(invalid(format!(
                            "static host ignored the HTTP Range request: {path}"
                        )));
                    }
                    if status.is_success() {
                        if response.content_length().is_some_and(|n| n > limit) {
                            return Err(invalid("HTTP object size limit"));
                        }
                        let expected = range.map(|(_, n)| n).or(response.content_length());
                        let mut b = Vec::new();
                        let read = response.take(limit + 1).read_to_end(&mut b);
                        let fetched = b.len();
                        self.metrics.add(fetched, class);
                        if fetched as u64 > limit {
                            return Err(invalid("HTTP object size limit"));
                        }
                        match read {
                            Ok(_) => {
                                if expected.is_some_and(|n| n != fetched as u64) {
                                    last = "truncated HTTP response".into();
                                } else {
                                    return Ok(Some(b));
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
    /// Detect the published layout; a v2 probe also loads its index list.
    fn layout(&mut self) -> Result<Layout> {
        if let Some(layout) = self.layout {
            return Ok(layout);
        }
        let layout = match self.fetch(INDEX_LIST, MAX_INDEX_LIST_BYTES, None, Class::Metadata)? {
            Some(list) => {
                self.load_indexes(&list)?;
                Layout::V2
            }
            None => Layout::V1,
        };
        self.layout = Some(layout);
        Ok(layout)
    }
    /// Cache newly listed indexes and forget removed ones. Returns false if a listed
    /// index disappeared meanwhile (the publisher merged it), so the list is stale.
    fn load_indexes(&mut self, list: &[u8]) -> Result<bool> {
        self.refreshes += 1;
        let list = parse_list(list)?;
        let known = self.cache.known_indexes()?;
        for name in known.difference(&list) {
            self.cache.forget_index(*name)?;
        }
        for name in list.difference(&known) {
            let Some(idx) = self.fetch(
                &pack_url(*name, "idx"),
                MAX_INDEX_BYTES,
                None,
                Class::Metadata,
            )?
            else {
                return Ok(false);
            };
            self.cache.add_index(*name, &parse_index(&idx, *name)?)?;
        }
        Ok(true)
    }
    fn refresh(&mut self) -> Result<bool> {
        while self.refreshes < MAX_REFRESHES {
            let list = self.get(INDEX_LIST, MAX_INDEX_LIST_BYTES, Class::Metadata)?;
            if self.load_indexes(&list)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn locate(&mut self, id: Id) -> Result<Location> {
        loop {
            if let Some(loc) = self.cache.pack_location(id)? {
                return Ok(loc);
            }
            if !self.refresh()? {
                return Err(invalid(format!(
                    "unavailable object: {id} (not in any listed pack)"
                )));
            }
        }
    }
    /// Fetch `[start, end)` of `pack`; a prefetch stashes every indexed object inside.
    /// `None` if the pack has been removed.
    fn pack_range(
        &mut self,
        pack: Id,
        start: u64,
        end: u64,
        class: Class,
    ) -> Result<Option<Vec<u8>>> {
        let limit = MAX_RANGE.max(MAX_CHUNK.max(MAX_METADATA) as u64) as usize;
        let range = Some((start, end - start));
        let Some(bytes) = self.fetch(&pack_url(pack, "pack"), limit, range, class)? else {
            return Ok(None);
        };
        if class != Class::Prefetch {
            // Requested objects are used directly; only speculative windows are stashed.
            return Ok(Some(bytes));
        }
        for (id, offset, length) in self.cache.pack_range(pack, start, end)? {
            let at = (offset - start) as usize;
            self.stash
                .insert(id, bytes[at..at + length as usize].to_vec());
        }
        Ok(Some(bytes))
    }
    /// A pack removed by server GC invalidates cached locations: reload and relocate.
    fn pack_object(&mut self, id: Id, limit: usize, class: Class) -> Result<Vec<u8>> {
        loop {
            let loc = self.locate(id)?;
            if loc.length as usize > limit {
                return Err(invalid("object size limit"));
            }
            let end = loc.offset + loc.length as u64;
            if let Some(b) = self.pack_range(loc.pack, loc.offset, end, class)? {
                return Ok(b);
            }
            self.cache.forget_pack(loc.pack)?;
            if !self.refresh()? {
                return Err(invalid(format!("unavailable pack: {} (404)", loc.pack)));
            }
        }
    }
    /// Group located objects into range requests: same pack, gaps of at most
    /// `RANGE_GAP`, at most `MAX_RANGE` bytes. Yields `(pack, start, end, members)`.
    fn runs(mut located: Vec<(Location, usize)>) -> Vec<Run> {
        located.sort_by_key(|(loc, _)| (loc.pack, loc.offset));
        let mut runs: Vec<Run> = vec![];
        for (loc, i) in located {
            let stop = loc.offset + loc.length as u64;
            match runs.last_mut() {
                Some((pack, start, end, members))
                    if *pack == loc.pack
                        && loc.offset <= *end + RANGE_GAP
                        && stop.max(*end) - *start <= MAX_RANGE =>
                {
                    *end = stop.max(*end);
                    members.push((loc, i));
                }
                _ => runs.push((loc.pack, loc.offset, stop, vec![(loc, i)])),
            }
        }
        runs
    }
    fn pack_data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        let mut out = vec![Vec::new(); wanted.len()];
        let mut located = Vec::with_capacity(wanted.len());
        for (i, &(id, n)) in wanted.iter().enumerate() {
            if n > MAX_CHUNK as u64 {
                return Err(invalid("chunk length limit"));
            }
            if let Some(b) = self.stash.take(id)
                && b.len() as u64 == n
                && data_id(&b) == id
            {
                out[i] = b;
                continue;
            }
            let loc = self.locate(id)?;
            if loc.length as u64 != n {
                return Err(invalid("downloaded chunk digest/length mismatch"));
            }
            located.push((loc, i));
        }
        for (pack, start, end, members) in Self::runs(located) {
            let Some(bytes) = self.pack_range(pack, start, end, Class::Chunk)? else {
                // Removed by server GC: fall back to individual relocation.
                for (_, i) in members {
                    out[i] = self.data(wanted[i].0, wanted[i].1)?;
                }
                continue;
            };
            for (loc, i) in members {
                let at = (loc.offset - start) as usize;
                let b = &bytes[at..at + loc.length as usize];
                if data_id(b) != wanted[i].0 {
                    return Err(invalid("downloaded chunk digest/length mismatch"));
                }
                out[i] = b.to_vec();
            }
        }
        Ok(out)
    }
    /// Fetch uncached objects with known locations in coalesced ranges, stashing them.
    fn pack_prefetch(&mut self, ids: &[Id]) -> Result<()> {
        let mut located = vec![];
        let mut budget = STASH_BYTES / 2;
        for (i, &id) in ids.iter().enumerate() {
            if self.stash.objects.contains_key(&id) || self.cache.contains(id)? {
                continue;
            }
            let Some(loc) = self.cache.pack_location(id)? else {
                continue;
            };
            let Some(rest) = budget.checked_sub(loc.length as usize) else {
                break;
            };
            budget = rest;
            located.push((loc, i));
        }
        // Single objects gain nothing over fetching them on demand.
        if located.len() < 2 {
            return Ok(());
        }
        for (pack, start, end, _) in Self::runs(located) {
            let mut at = start;
            // Stash windows are bounded so they are never mistaken for chunk runs.
            while at < end {
                let stop = end.min(at + MAX_CHUNK.max(MAX_METADATA) as u64);
                if self.pack_range(pack, at, stop, Class::Prefetch)?.is_none() {
                    return Ok(());
                }
                at = stop;
            }
        }
        Ok(())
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
        if self.cache.contains(id)? {
            match self.cache.object(id) {
                Ok(object) => {
                    self.metrics.objects_reused += 1;
                    return Ok(object);
                }
                // The cache is not fully durable: heal a damaged entry by refetching it.
                Err(e) => {
                    tracing::warn!(%id, %e, "discarding corrupt cached metadata");
                    self.cache.forget_object(id)?;
                }
            }
        }
        if let Some(b) = self.stash.take(id) {
            return self.cache.import_object(id, &b);
        }
        let b = match self.layout()? {
            Layout::V1 => self.get(&Self::object_path(id), MAX_METADATA, Class::Metadata)?,
            Layout::V2 => self.pack_object(id, MAX_METADATA, Class::Metadata)?,
        };
        self.cache.import_object(id, &b)
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let b = match self.stash.take(id) {
            Some(b) => b,
            None => match self.layout()? {
                Layout::V1 => self.get(&Self::object_path(id), length as usize, Class::Chunk)?,
                Layout::V2 => self.pack_object(id, length as usize, Class::Chunk)?,
            },
        };
        if b.len() as u64 != length || data_id(&b) != id {
            return Err(invalid("downloaded chunk digest/length mismatch"));
        }
        Ok(b)
    }
    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        match self.layout()? {
            Layout::V1 => wanted.iter().map(|&(id, n)| self.data(id, n)).collect(),
            Layout::V2 => self.pack_data_many(wanted),
        }
    }
    fn prefetch(&mut self, ids: &[Id]) {
        if self.layout.is_some_and(|l| l == Layout::V2)
            && let Err(e) = self.pack_prefetch(ids)
        {
            // Best effort: the objects are fetched individually when requested.
            tracing::debug!(%e, "prefetch failed");
        }
    }
    fn latest(&mut self) -> Result<Id> {
        let path = match self.layout()? {
            Layout::V1 => "v1/refs/latest",
            Layout::V2 => "v2/refs/latest",
        };
        parse_ref(&self.get(path, 65, Class::Metadata)?)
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
            hardlinks: false,
        };
        let snapshot = store.put_object(&object).unwrap();
        store.publish_ref(snapshot).unwrap();
        let cache = Store::metadata(t.path().join("state")).unwrap();
        let url = reqwest::Url::from_directory_path(&store.root).unwrap();
        let mut source = UrlSource::new(url.as_str(), cache, false).unwrap();
        assert_eq!(source.latest().unwrap(), snapshot);
        assert_eq!(source.object(snapshot).unwrap(), object);
        assert_eq!(source.data(data, 5).unwrap(), b"hello");
        std::fs::remove_file(store.path(data)).unwrap();
        assert!(source.data(data, 5).is_err());
        assert!(!source.cache.contains(data).unwrap());
        assert_eq!(source.object(snapshot).unwrap(), object);
        assert_eq!(source.metrics.requests, 0);
        assert_eq!(source.metrics.objects_reused, 1);
        source.pending(snapshot).unwrap();
        assert_eq!(
            source.cache.metadata_refs("pending").unwrap(),
            vec![snapshot]
        );
        assert!(!store.root.join("private/pending").exists());

        let bad = store.put_data(b"wrong").unwrap();
        std::fs::write(store.path(bad), b"other").unwrap();
        assert!(source.data(bad, 5).is_err());
        assert!(!source.cache.contains(bad).unwrap());
        let metadata = store
            .put_object(&Object::Snapshot {
                root: bad,
                params: Default::default(),
                hardlinks: false,
            })
            .unwrap();
        std::fs::write(store.path(metadata), b"invalid").unwrap();
        assert!(source.object(metadata).is_err());
        assert!(!source.cache.contains(metadata).unwrap());
    }

    #[test]
    fn file_source_reads_packed_stores_and_coalesces_chunks() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::create(t.path().join("store"), mersync_store::Format::V2).unwrap();
        let batch = store.publication_batch().unwrap();
        let chunks: Vec<_> = (0..5u8)
            .map(|i| {
                let b = vec![i; 1000 + i as usize];
                (batch.put_data(&b).unwrap(), b)
            })
            .collect();
        let object = Object::Snapshot {
            root: chunks[0].0,
            params: Default::default(),
            hardlinks: false,
        };
        let snapshot = batch.put_object(&object).unwrap();
        batch.publish_ref(snapshot).unwrap();
        let cache = Store::metadata(t.path().join("state")).unwrap();
        let url = reqwest::Url::from_directory_path(&store.root).unwrap();
        let mut source = UrlSource::new(url.as_str(), cache, false).unwrap();
        assert_eq!(source.latest().unwrap(), snapshot);
        assert_eq!(source.object(snapshot).unwrap(), object);
        let wanted: Vec<_> = chunks
            .iter()
            .rev()
            .map(|(id, b)| (*id, b.len() as u64))
            .collect();
        let before = source.metrics.chunk_bytes;
        let got = source.data_many(&wanted).unwrap();
        assert_eq!(
            got,
            chunks
                .iter()
                .rev()
                .map(|(_, b)| b.clone())
                .collect::<Vec<_>>()
        );
        // Adjacent objects are read as one range.
        assert_eq!(source.metrics.chunk_bytes - before, 5010);
        assert_eq!(
            source.cache.known_indexes().unwrap(),
            store.index_list().unwrap()
        );
        assert!(source.data_many(&[(chunks[0].0, 999)]).is_err());
        assert!(source.data(Id([3; 32]), 5).is_err());
    }

    #[test]
    fn file_url_validation() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
        let cache = Store::metadata(t.path().join("state")).unwrap();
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
