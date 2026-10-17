mod auth;
mod progress;
mod ranges;
pub use auth::AuthConfig;
pub use progress::{Progress, ProgressEvent, ProgressSnapshot};

use mersync_core::{Id, MAX_CHUNK, MAX_METADATA, Object, OrInvalid, Result, check_chunk, invalid};
use mersync_store::{
    INDEX_LIST, Location, MAX_INDEX_BYTES, MAX_INDEX_LIST_BYTES, Root, Store, bounded_read,
    open_nofollow, pack_url, parse_index, parse_list, parse_ref,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::Read,
    os::unix::fs::FileExt,
    time::Duration,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransferMode {
    Selective,
    /// Resolve locations in bulk without speculative payload reads during validation.
    FullMetadata,
    /// Reconstruct a full installation using shared pack blocks.
    FullContent,
}

pub trait Source {
    fn object(&mut self, id: Id) -> Result<Object>;
    /// Verified local metadata only; never trigger a network read.
    fn cached_object(&mut self, _id: Id) -> Result<Option<Object>> {
        Ok(None)
    }
    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>>;
    /// Fetch several verified chunks, in request order. Sources may coalesce requests.
    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        wanted.iter().map(|&(id, n)| self.data(id, n)).collect()
    }
    fn latest(&mut self) -> Result<Id>;
    /// The snapshot a public named ref points at.
    fn named_target(&mut self, _name: &str) -> Result<Id> {
        Err(invalid("this source has no named refs"))
    }
    /// Full installations may trade index bytes and bounded read-ahead for fewer roundtrips.
    /// Restore Selective when the operation finishes, including on failure.
    fn transfer_mode(&mut self, _mode: TransferMode) -> Result<()> {
        Ok(())
    }
    /// Hint that these objects will be requested soon; sources may fetch them together.
    fn prefetch(&mut self, _ids: &[Id]) {}
    fn pending(&mut self, _id: Id) -> Result<()> {
        Ok(())
    }
    fn clear_pending(&mut self, _id: Id) -> Result<()> {
        Ok(())
    }
    /// Record `id` as the snapshot kept for `root`; the previous one may be collected.
    fn keep_root(&mut self, _root: Root, _id: Id) -> Result<()> {
        Ok(())
    }
    fn reused_data(&mut self) {}
    fn progress(&mut self, _event: ProgressEvent) {}
}

#[doc(hidden)]
pub use {mersync_core as __core, mersync_store as __store};

/// Implement the listed `Source` methods of a wrapper by forwarding them to its
/// `&mut dyn Source` field (a name or tuple index): `forward_source!(field: object,
/// latest, ...);` inside an
/// `impl Source` block. Methods that are not listed keep their own definitions.
#[macro_export]
macro_rules! forward_source {
    ($field:tt: $($method:ident),+ $(,)?) => {
        $($crate::forward_source!(@one $field $method);)+
    };
    (@one $f:tt object) => {
        fn object(&mut self, id: $crate::__core::Id) -> $crate::__core::Result<$crate::__core::Object> {
            self.$f.object(id)
        }
    };
    (@one $f:tt cached_object) => {
        fn cached_object(
            &mut self,
            id: $crate::__core::Id,
        ) -> $crate::__core::Result<Option<$crate::__core::Object>> {
            self.$f.cached_object(id)
        }
    };
    (@one $f:tt data) => {
        fn data(&mut self, id: $crate::__core::Id, length: u64) -> $crate::__core::Result<Vec<u8>> {
            self.$f.data(id, length)
        }
    };
    (@one $f:tt data_many) => {
        fn data_many(
            &mut self,
            wanted: &[($crate::__core::Id, u64)],
        ) -> $crate::__core::Result<Vec<Vec<u8>>> {
            self.$f.data_many(wanted)
        }
    };
    (@one $f:tt latest) => {
        fn latest(&mut self) -> $crate::__core::Result<$crate::__core::Id> {
            self.$f.latest()
        }
    };
    (@one $f:tt named_target) => {
        fn named_target(&mut self, name: &str) -> $crate::__core::Result<$crate::__core::Id> {
            self.$f.named_target(name)
        }
    };
    (@one $f:tt transfer_mode) => {
        fn transfer_mode(&mut self, mode: $crate::TransferMode) -> $crate::__core::Result<()> {
            self.$f.transfer_mode(mode)
        }
    };
    (@one $f:tt prefetch) => {
        fn prefetch(&mut self, ids: &[$crate::__core::Id]) {
            self.$f.prefetch(ids)
        }
    };
    (@one $f:tt pending) => {
        fn pending(&mut self, id: $crate::__core::Id) -> $crate::__core::Result<()> {
            self.$f.pending(id)
        }
    };
    (@one $f:tt clear_pending) => {
        fn clear_pending(&mut self, id: $crate::__core::Id) -> $crate::__core::Result<()> {
            self.$f.clear_pending(id)
        }
    };
    (@one $f:tt keep_root) => {
        fn keep_root(
            &mut self,
            root: $crate::__store::Root,
            id: $crate::__core::Id,
        ) -> $crate::__core::Result<()> {
            self.$f.keep_root(root, id)
        }
    };
    (@one $f:tt reused_data) => {
        fn reused_data(&mut self) {
            self.$f.reused_data()
        }
    };
    (@one $f:tt progress) => {
        fn progress(&mut self, event: $crate::ProgressEvent) {
            self.$f.progress(event)
        }
    };
}

impl Source for Store {
    fn pending(&mut self, id: Id) -> Result<()> {
        Store::pending(self, id)
    }
    fn clear_pending(&mut self, id: Id) -> Result<()> {
        Store::clear_pending(self, id)
    }
    fn keep_root(&mut self, _root: Root, id: Id) -> Result<()> {
        Store::retain(self, id)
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
    fn named_target(&mut self, name: &str) -> Result<Id> {
        Ok(self.named_ref(name)?.snapshot)
    }
}

/// Transfer statistics of a `UrlSource`.
#[derive(Default, Clone, Debug, serde::Serialize)]
pub struct Metrics {
    pub requests: u64,
    /// Largest number of requests scheduled concurrently.
    pub max_in_flight: u64,
    pub metadata_bytes: u64,
    pub chunk_bytes: u64,
    /// Speculative ranges and cold-sync blocks containing metadata and/or chunks.
    pub prefetch_bytes: u64,
    pub objects_reused: u64,
}

/// What a response is counted as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Class {
    Metadata,
    Chunk,
    Prefetch,
}

impl std::fmt::Display for Class {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Class::Metadata => "metadata",
            Class::Chunk => "chunks",
            Class::Prefetch => "prefetch",
        })
    }
}

/// The HTTP Range header value `bytes=a-b,...`; `None` requests the whole file.
fn range_header(ranges: &[(u64, u64)]) -> Option<String> {
    (!ranges.is_empty()).then(|| {
        let spans: Vec<_> = ranges
            .iter()
            .map(|&(a, n)| format!("{a}-{}", a + n.max(1) - 1))
            .collect();
        format!("bytes={}", spans.join(","))
    })
}

enum Backend {
    Http {
        base: reqwest::Url,
        client: reqwest::blocking::Client,
        credentials: Option<auth::Credentials>,
    },
    File {
        root: std::path::PathBuf,
    },
}

/// Parse a source URL, which must not carry a query, fragment or credentials.
fn parse_source_url(url: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(url).or_invalid()?;
    if url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid(
            "source URL must not contain query/fragment/credentials",
        ));
    }
    Ok(url)
}

/// The local directory of a `file://` source URL, or `None` for other schemes.
pub fn file_url_path(url: &str) -> Result<Option<std::path::PathBuf>> {
    let url = parse_source_url(url)?;
    if url.scheme() != "file" {
        return Ok(None);
    }
    url.to_file_path()
        .map(Some)
        .map_err(|_| invalid("file URL must specify a local absolute directory path"))
}

impl Backend {
    fn open(url: &str, allow_http: bool, auth: &AuthConfig) -> Result<Self> {
        auth.validate()?;
        if let Some(root) = file_url_path(url)? {
            if !auth.is_empty() {
                return Err(invalid(
                    "HTTP/TLS authentication options cannot be used with file URLs",
                ));
            }
            let root = root.canonicalize()?;
            let is_dir = |p: &str| {
                std::fs::symlink_metadata(root.join(p)).is_ok_and(|m| m.file_type().is_dir())
            };
            if !is_dir("v1/refs") || !is_dir("v1/packs") {
                return Err(invalid("file URL must point to a mersync store directory"));
            }
            return Ok(Self::File { root });
        }
        let mut base = parse_source_url(url)?;
        if !matches!(base.scheme(), "https" | "http") || (!allow_http && base.scheme() != "https") {
            return Err(invalid(
                "source URL must be a file:// or HTTPS directory URL (or explicit --allow-http)",
            ));
        }
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        if base.scheme() != "https" && (auth.client_cert.is_some() || auth.ca_cert.is_some()) {
            return Err(invalid("TLS certificate options require an HTTPS URL"));
        }
        let origin = base.origin();
        let authenticated = auth.authenticated();
        let policy = reqwest::redirect::Policy::custom(move |attempt| {
            if authenticated && attempt.url().origin() != origin {
                return attempt.error("authenticated redirects must stay on the same origin");
            }
            if attempt.previous().len() >= 5 || (!allow_http && attempt.url().scheme() != "https") {
                attempt.error("unsafe/excessive redirect")
            } else {
                attempt.follow()
            }
        });
        let builder = reqwest::blocking::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .redirect(policy);
        let (builder, credentials) = auth.configure(builder)?;
        let client = builder
            .build()
            .map_err(|_| invalid("could not configure HTTP/TLS client"))?;
        Ok(Self::Http {
            base,
            client,
            credentials,
        })
    }
}

/// Validate URL, credential references and TLS material without contacting the server.
pub fn check_url_with_auth(url: &str, allow_http: bool, auth: &AuthConfig) -> Result<()> {
    Backend::open(url, allow_http, auth).map(drop)
}

/// Chunks this close together in one pack are fetched with a single range request.
const RANGE_GAP: u64 = 16 * 1024;
/// Upper bound on the bytes of one coalesced range request.
const MAX_RANGE: u64 = 16 * 1024 * 1024;
/// Aligned blocks shared across files during a full installation.
const BULK_BLOCK: u64 = 8 * 1024 * 1024;
/// Index list reloads per run; a miss after these is a missing object.
const MAX_REFRESHES: u32 = 3;
/// Bytes of not-yet-verified objects kept from coalesced range responses.
const STASH_BYTES: usize = 64 * 1024 * 1024;

/// Objects that arrived inside a range response but were not requested yet. They are
/// verified like any download when they are used; the oldest are dropped first.
#[derive(Default)]
struct Stash {
    /// Each object with the insertion sequence number of its `order` entry.
    objects: BTreeMap<Id, (u64, Vec<u8>)>,
    /// Insertion order; entries whose sequence no longer matches were taken.
    order: VecDeque<(u64, Id)>,
    next: u64,
    bytes: usize,
}

impl Stash {
    fn insert(&mut self, id: Id, b: Vec<u8>) {
        if self.objects.contains_key(&id) || b.len() > STASH_BYTES {
            return;
        }
        self.bytes += b.len();
        self.objects.insert(id, (self.next, b));
        self.order.push_back((self.next, id));
        self.next += 1;
        while self.bytes > STASH_BYTES {
            let (seq, old) = self.order.pop_front().unwrap();
            if self.objects.get(&old).is_some_and(|(s, _)| *s == seq) {
                self.bytes -= self.objects.remove(&old).unwrap().1.len();
            }
        }
        if self.order.len() > 2 * self.objects.len() + 64 {
            let objects = &self.objects;
            self.order
                .retain(|(seq, id)| objects.get(id).is_some_and(|(s, _)| s == seq));
        }
    }

    fn take(&mut self, id: Id) -> Option<Vec<u8>> {
        let (_, b) = self.objects.remove(&id)?;
        self.bytes -= b.len();
        Some(b)
    }

    fn contains(&self, id: &Id) -> bool {
        self.objects.contains_key(id)
    }

    fn get(&self, id: &Id) -> Option<&[u8]> {
        self.objects.get(id).map(|(_, b)| &b[..])
    }
}

/// One coalesced range request: pack, byte range, and the located objects inside.
type Run = (Id, u64, u64, Vec<(Location, usize)>);
#[derive(Default)]
struct BulkSpool {
    file: Option<std::fs::File>,
    blocks: BTreeMap<(Id, u64), (u64, usize)>,
    length: u64,
}

struct PackWindow {
    pack: Id,
    start: u64,
    bytes: Vec<u8>,
}

pub struct UrlSource {
    bulk: bool,
    read_ahead: bool,
    pack_lengths: BTreeMap<Id, u64>,
    windows: VecDeque<PackWindow>,
    window_bytes: usize,
    spool: BulkSpool,
    backend: Backend,
    refreshes: u32,
    stash: Stash,
    lookup_root: Option<Id>,
    lookup_pages: Stash,
    pub cache: Store,
    /// Request and byte counters, shared with network workers and observers.
    progress: Progress,
    max_in_flight: u64,
    objects_reused: u64,
}

impl UrlSource {
    /// Count transfers in `progress`, which observers can read while a sync runs.
    /// Call this before transferring: earlier counts stay with the previous counters.
    pub fn observe_progress(&mut self, progress: Progress) {
        self.progress = progress;
    }

    /// Transfer statistics so far.
    pub fn metrics(&self) -> Metrics {
        let s = self.progress.snapshot();
        Metrics {
            requests: s.requests,
            max_in_flight: self.max_in_flight,
            metadata_bytes: s.metadata_bytes,
            chunk_bytes: s.chunk_bytes,
            prefetch_bytes: s.prefetch_bytes,
            objects_reused: self.objects_reused,
        }
    }

    /// Fetch the public version catalog with the same authentication as sync.
    pub fn ref_catalog(&mut self) -> Result<mersync_store::RefCatalog> {
        let bytes = self.fetch("v1/refs/catalog.json", 16 * 1024 * 1024, None, Class::Metadata)?
            .ok_or_else(|| invalid("store has no version catalog; run `mersync store reindex STORE` on the publisher"))?;
        mersync_store::RefCatalog::decode(&bytes)
    }

    pub fn new(url: &str, cache: Store, allow_http: bool) -> Result<Self> {
        Self::with_auth(url, cache, allow_http, &AuthConfig::default())
    }

    pub fn with_auth(url: &str, cache: Store, allow_http: bool, auth: &AuthConfig) -> Result<Self> {
        Ok(Self {
            bulk: false,
            read_ahead: false,
            pack_lengths: BTreeMap::new(),
            windows: VecDeque::new(),
            window_bytes: 0,
            spool: BulkSpool::default(),
            backend: Backend::open(url, allow_http, auth)?,
            refreshes: 0,
            stash: Stash::default(),
            lookup_root: None,
            lookup_pages: Stash::default(),
            cache,
            progress: Progress::default(),
            max_in_flight: 0,
            objects_reused: 0,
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
        if matches!(self.backend, Backend::Http { .. }) {
            self.max_in_flight = self.max_in_flight.max(1);
        }
        let ranges = range.as_slice();
        Self::fetch_ranges(&self.backend, &self.progress, path, limit, ranges, class)
    }

    /// GET a whole file (no `ranges`) of at most `limit` bytes, or the given byte
    /// ranges of it, concatenated in request order. Several ranges use one multipart
    /// request if the server supports it. `None` means 404.
    fn fetch_ranges(
        backend: &Backend,
        progress: &Progress,
        path: &str,
        limit: usize,
        ranges: &[(u64, u64)],
        class: Class,
    ) -> Result<Option<Vec<u8>>> {
        let requested: u64 = ranges.iter().map(|(_, n)| n).sum();
        if requested > limit as u64 {
            return Err(invalid("oversized source range"));
        }
        let header = range_header(ranges);
        let description = header.as_deref().unwrap_or("whole file");
        if let Backend::File { root } = backend {
            let path = root.join(path);
            match std::fs::symlink_metadata(path.parent().unwrap()) {
                Ok(m) if m.is_dir() => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
                _ => return Err(invalid("unsafe source object/ref directory")),
            }
            let b = if ranges.is_empty() {
                match bounded_read(&path, limit) {
                    Err(mersync_core::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(None);
                    }
                    r => r?,
                }
            } else {
                let file = match open_nofollow(&path) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    f => f?,
                };
                if !file.metadata()?.is_file() {
                    return Err(invalid("source pack is not a regular file"));
                }
                let mut b = vec![0; requested as usize];
                let mut at = 0;
                for &(offset, n) in ranges {
                    file.read_exact_at(&mut b[at..at + n as usize], offset)?;
                    at += n as usize;
                }
                b
            };
            progress.transfer(b.len(), class);
            tracing::debug!(
                "read {} [{description}] -> {} bytes ({class})",
                path.display(),
                b.len()
            );
            return Ok(Some(b));
        }
        let Backend::Http {
            base,
            client,
            credentials,
        } = backend
        else {
            unreachable!()
        };
        if !ranges.is_empty() && requested == 0 {
            return Ok(Some(vec![]));
        }
        let url = base.join(path).or_invalid()?;
        let multi = ranges.len() > 1;
        // Multipart responses add bounded part headers.
        let limit = match ranges.len() {
            0 => limit as u64,
            1 => requested,
            n => requested + n as u64 * 4096,
        };
        let mut last = String::new();
        for attempt in 0..4u64 {
            progress.request();
            let started = std::time::Instant::now();
            let mut request = client
                .get(url.clone())
                .header(reqwest::header::CACHE_CONTROL, "no-cache");
            if let Some(credentials) = credentials {
                request = credentials.apply(request);
            }
            if let Some(header) = &header {
                request = request.header(reqwest::header::RANGE, header);
            }
            match request.send() {
                Ok(response) => {
                    let status = response.status();
                    let protocol = response.version();
                    if status == reqwest::StatusCode::NOT_FOUND {
                        tracing::debug!("GET {url} [{description}] -> 404");
                        return Ok(None);
                    }
                    if multi && matches!(status.as_u16(), 200 | 400 | 416 | 501) {
                        tracing::debug!(
                            "multi-range unsupported ({status}); retrying separate ranges"
                        );
                        // Drop an ignored/unimplemented response without downloading a pack.
                        drop(response);
                        return Self::fetch_separate(backend, progress, path, ranges, class);
                    }
                    if !ranges.is_empty() && status == reqwest::StatusCode::OK {
                        return Err(invalid(format!(
                            "static host ignored the HTTP Range request: {path}"
                        )));
                    }
                    if status.is_success() {
                        let content_type = response
                            .headers()
                            .get(reqwest::header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        if multi
                            && !content_type
                                .to_ascii_lowercase()
                                .starts_with("multipart/byteranges")
                        {
                            drop(response);
                            return Self::fetch_separate(backend, progress, path, ranges, class);
                        }
                        if response.content_length().is_some_and(|n| n > limit) {
                            return Err(invalid("HTTP object size limit"));
                        }
                        let expected = if ranges.len() == 1 {
                            Some(requested)
                        } else {
                            response.content_length()
                        };
                        let mut b = Vec::new();
                        let read = (|| -> std::io::Result<()> {
                            let mut response = response.take(limit + 1);
                            let mut buffer = [0u8; 64 * 1024];
                            loop {
                                let n = response.read(&mut buffer)?;
                                if n == 0 {
                                    return Ok(());
                                }
                                progress.transfer(n, class);
                                b.extend_from_slice(&buffer[..n]);
                            }
                        })();
                        let fetched = b.len();
                        if fetched as u64 > limit {
                            return Err(invalid("HTTP object size limit"));
                        }
                        match read {
                            Ok(_) => {
                                if expected.is_some_and(|n| n != fetched as u64) {
                                    last = "truncated HTTP response".into();
                                } else {
                                    tracing::debug!(
                                        "GET {url} [{protocol:?}] [{description}] -> {}, {fetched} bytes ({class}) in {} ms",
                                        status.as_u16(),
                                        started.elapsed().as_millis()
                                    );
                                    if multi {
                                        return ranges::decode(&content_type, &b, ranges).map(Some);
                                    }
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
                tracing::warn!("GET {url} failed ({last}); retrying");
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

    /// Fetch several ranges with one request each, for servers without multipart support.
    fn fetch_separate(
        backend: &Backend,
        progress: &Progress,
        path: &str,
        ranges: &[(u64, u64)],
        class: Class,
    ) -> Result<Option<Vec<u8>>> {
        let mut out = vec![];
        for &range in ranges {
            let n = range.1 as usize;
            let Some(bytes) = Self::fetch_ranges(backend, progress, path, n, &[range], class)?
            else {
                return Ok(None);
            };
            out.extend(bytes);
        }
        Ok(Some(out))
    }

    /// Fetch each run's byte range. Over HTTP, disjoint ranges of one pack are combined
    /// without fetching the intervening gaps: at most 16 ranges and 16 MiB per request.
    fn fetch_runs(&mut self, runs: &[Run], class: Class) -> Result<Vec<Option<Vec<u8>>>> {
        if self.read_ahead {
            return runs
                .iter()
                .map(|(pack, start, end, _)| self.pack_range(*pack, *start, *end, class))
                .collect();
        }
        let mut groups: Vec<(Id, Vec<(u64, u64)>)> = vec![];
        for (pack, start, end, _) in runs {
            let n = end - start;
            if let Some((last, ranges)) = groups.last_mut()
                && last == pack
                && ranges.len() < 16
                && ranges.iter().map(|(_, n)| n).sum::<u64>() + n <= MAX_RANGE
            {
                ranges.push((*start, n));
            } else {
                groups.push((*pack, vec![(*start, n)]));
            }
        }
        let mut out = vec![];
        // Limit total response buffers to 64 MiB plus bounded multipart headers.
        for wave in groups.chunks(4) {
            let results = self.fetch_wave(wave, |backend, progress, (pack, ranges)| {
                let limit = ranges.iter().map(|(_, n)| *n as usize).sum();
                let path = pack_url(*pack, "pack");
                Self::fetch_ranges(backend, progress, &path, limit, ranges, class)
            })?;
            for ((_, ranges), bytes) in wave.iter().zip(results) {
                match bytes {
                    None => out.extend(ranges.iter().map(|_| None)),
                    Some(bytes) if ranges.len() == 1 => out.push(Some(bytes)),
                    Some(bytes) => {
                        let mut at = 0;
                        for &(_, n) in ranges {
                            out.push(Some(bytes[at..at + n as usize].to_vec()));
                            at += n as usize;
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Fetch whole files of at most `limit` bytes, in waves of 16 concurrent requests.
    fn fetch_many(
        &mut self,
        paths: &[String],
        limit: usize,
        class: Class,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        if paths.len() > 1 {
            tracing::debug!(
                "lookup batch: {} page requests, concurrency <= 16",
                paths.len()
            );
        }
        let mut out = Vec::with_capacity(paths.len());
        for wave in paths.chunks(16) {
            out.extend(self.fetch_wave(wave, |backend, progress, path| {
                Self::fetch_ranges(backend, progress, path, limit, &[], class)
            })?);
        }
        Ok(out)
    }

    /// Execute one bounded wave of requests and return the results in request order.
    /// HTTP requests run concurrently: workers share the connection pool and the
    /// counters, never the mutable cache. Every worker is joined before the first
    /// error is returned. Callers choose wave sizes to bound concurrency and memory.
    fn fetch_wave<T: Sync>(
        &mut self,
        wave: &[T],
        fetch: impl Fn(&Backend, &Progress, &T) -> Result<Option<Vec<u8>>> + Sync,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let (backend, progress) = (&self.backend, &self.progress);
        if matches!(backend, Backend::File { .. }) {
            return wave.iter().map(|r| fetch(backend, progress, r)).collect();
        }
        self.max_in_flight = self.max_in_flight.max(wave.len() as u64);
        if let [request] = wave {
            return Ok(vec![fetch(backend, progress, request)?]);
        }
        let results = std::thread::scope(|scope| {
            let handles: Vec<_> = wave
                .iter()
                .map(|request| {
                    let fetch = &fetch;
                    scope.spawn(move || fetch(backend, progress, request))
                })
                .collect();
            handles.into_iter().map(|h| h.join()).collect::<Vec<_>>()
        });
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|_| Err(invalid("HTTP worker panicked"))))
            .collect()
    }

    /// Resolve a bounded batch breadth-first, fetching each shared radix page once.
    fn locate_many(&mut self, ids: &[Id]) -> Result<Vec<Location>> {
        use mersync_store::{LookupNode, MAX_LOOKUP_BYTES, lookup_url};
        loop {
            let mut locations = BTreeMap::new();
            for &id in ids {
                if let Some(loc) = self.cache.pack_location(id)? {
                    locations.insert(id, loc);
                }
            }
            if ids.iter().all(|id| locations.contains_key(id)) {
                return Ok(ids.iter().map(|id| locations[id]).collect());
            }
            if let Some(root) = self.lookup_root {
                let mut pending: Vec<_> = ids
                    .iter()
                    .filter(|id| !locations.contains_key(id))
                    .map(|&id| (id, root))
                    .collect();
                for depth in 0..=64 {
                    if pending.is_empty() {
                        break;
                    }
                    let pages: BTreeSet<_> = pending.iter().map(|(_, page)| *page).collect();
                    let missing: Vec<_> = pages
                        .iter()
                        .filter(|id| !self.lookup_pages.contains(id))
                        .copied()
                        .collect();
                    let paths: Vec<_> = missing.iter().map(|&id| lookup_url(id)).collect();
                    let fetched = self.fetch_many(&paths, MAX_LOOKUP_BYTES, Class::Metadata)?;
                    let mut nodes = BTreeMap::new();
                    for (id, bytes) in missing.into_iter().zip(fetched) {
                        if let Some(bytes) = bytes {
                            nodes.insert(id, LookupNode::decode(&bytes, id)?);
                            self.lookup_pages.insert(id, bytes);
                        }
                    }
                    for page in pages {
                        if !nodes.contains_key(&page)
                            && let Some(bytes) = self.lookup_pages.get(&page)
                        {
                            nodes.insert(page, LookupNode::decode(bytes, page)?);
                        }
                    }
                    for (page, node) in &nodes {
                        if let LookupNode::Leaf(entries) = node {
                            self.cache.add_index(*page, entries)?;
                        }
                    }
                    let mut next = vec![];
                    for (id, page) in pending {
                        match nodes.get(&page) {
                            Some(LookupNode::Leaf(entries)) => {
                                if let Ok(i) = entries.binary_search_by_key(&id, |(id, _)| *id) {
                                    locations.insert(id, entries[i].1);
                                }
                            }
                            Some(LookupNode::Branch(children)) if depth < 64 => {
                                if let Some(page) = children[LookupNode::slot(id, depth)] {
                                    next.push((id, page));
                                }
                            }
                            Some(LookupNode::Branch(_)) => {
                                return Err(invalid("lookup depth limit"));
                            }
                            None => {}
                        }
                    }
                    pending = next;
                }
                if ids.iter().all(|id| locations.contains_key(id)) {
                    return Ok(ids.iter().map(|id| locations[id]).collect());
                }
            }
            if !self.refresh()? {
                return Err(invalid("unavailable object (not in any listed pack)"));
            }
        }
    }

    /// Cache newly listed indexes and forget removed ones. Returns false if a listed
    /// index disappeared meanwhile (the publisher merged it), so the list is stale.
    fn load_indexes(&mut self, list: &[u8]) -> Result<bool> {
        let list = parse_list(list)?;
        let known = self.cache.known_indexes()?;
        tracing::debug!(
            "index list: {} indexes, {} new, {} dropped",
            list.len(),
            list.difference(&known).count(),
            known.difference(&list).count()
        );
        for name in known.difference(&list) {
            self.cache.forget_index(*name)?;
        }
        // Bulk transfers need pack lengths as well as locations. Reload the compact
        // indexes once even if a previous selective lookup populated this cache.
        for name in &list {
            let Some(idx) = self.fetch(
                &pack_url(*name, "idx"),
                MAX_INDEX_BYTES,
                None,
                Class::Metadata,
            )?
            else {
                return Ok(false);
            };
            let index = parse_index(&idx, *name)?;
            tracing::debug!(
                "cached index {name}: {} objects in {} packs",
                index.entries.len(),
                index.packs.len()
            );
            self.pack_lengths
                .extend(index.packs.iter().map(|(&id, &n)| (id, n)));
            self.cache.add_index(*name, &index.entries)?;
        }
        Ok(true)
    }

    fn refresh(&mut self) -> Result<bool> {
        while self.refreshes < MAX_REFRESHES {
            self.refreshes += 1;
            let bytes = self.get(mersync_store::LOOKUP_REF, 130, Class::Metadata)?;
            let (_, root) = mersync_store::parse_lookup_ref(&bytes)?;
            self.cache.use_lookup_root(root)?;
            self.lookup_root = Some(root);
            if self.bulk {
                let list = self.get(INDEX_LIST, MAX_INDEX_LIST_BYTES, Class::Metadata)?;
                if self.load_indexes(&list)? {
                    return Ok(true);
                }
                continue;
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn locate(&mut self, id: Id) -> Result<Location> {
        let loc = self.locate_many(&[id])?[0];
        tracing::trace!(
            "object {id}: pack {} bytes={}+{}",
            loc.pack,
            loc.offset,
            loc.length
        );
        Ok(loc)
    }

    /// Read aligned pack blocks, reusing bytes across metadata and payload requests.
    /// Metadata found incidentally is verified and persisted; content uses bounded RAM
    /// backed by an anonymous temporary file, discarded at the end of the operation.
    fn bulk_range(&mut self, pack: Id, start: u64, end: u64) -> Result<Option<Vec<u8>>> {
        let Some(&length) = self.pack_lengths.get(&pack) else {
            return self.fetch(
                &pack_url(pack, "pack"),
                MAX_RANGE as usize,
                Some((start, end - start)),
                Class::Prefetch,
            );
        };
        if end > length || start >= end || end - start > MAX_RANGE {
            return Err(invalid("invalid bulk pack range"));
        }
        let mut out = Vec::with_capacity((end - start) as usize);
        let mut at = start;
        while at < end {
            let block = at / BULK_BLOCK * BULK_BLOCK;
            let position = self
                .windows
                .iter()
                .position(|w| w.pack == pack && w.start == block);
            let window = if let Some(position) = position {
                self.windows.remove(position).unwrap()
            } else if let Some(&(offset, n)) = self.spool.blocks.get(&(pack, block)) {
                let mut bytes = vec![0; n];
                self.spool
                    .file
                    .as_ref()
                    .unwrap()
                    .read_exact_at(&mut bytes, offset)?;
                self.window_bytes += bytes.len();
                PackWindow {
                    pack,
                    start: block,
                    bytes,
                }
            } else {
                let stop = length.min(block + BULK_BLOCK);
                let Some(bytes) = self.fetch(
                    &pack_url(pack, "pack"),
                    BULK_BLOCK as usize,
                    Some((block, stop - block)),
                    Class::Prefetch,
                )?
                else {
                    return Ok(None);
                };
                // An anonymous temporary file is removed even on process termination.
                // It prevents path-order traversal from downloading evicted blocks again.
                if self.spool.file.is_none() {
                    self.spool.file = Some(tempfile::tempfile_in(&self.cache.root)?);
                }
                self.spool
                    .file
                    .as_ref()
                    .unwrap()
                    .write_all_at(&bytes, self.spool.length)?;
                self.spool
                    .blocks
                    .insert((pack, block), (self.spool.length, bytes.len()));
                self.spool.length += bytes.len() as u64;
                // Pack indexes do not record object kinds. Decode only objects that
                // verify as metadata; chunk bytes never enter the metadata database.
                for (id, offset, n) in self.cache.pack_range(pack, block, stop)? {
                    let offset = (offset - block) as usize;
                    let b = &bytes[offset..offset + n as usize];
                    if Object::decode(b, id).is_ok() {
                        self.cache.import_object(id, b)?;
                    }
                }
                self.window_bytes += bytes.len();
                PackWindow {
                    pack,
                    start: block,
                    bytes,
                }
            };
            let offset = (at - block) as usize;
            let n = ((end - at) as usize).min(window.bytes.len() - offset);
            out.extend_from_slice(&window.bytes[offset..offset + n]);
            at += n as u64;
            self.windows.push_back(window);
            while self.window_bytes > STASH_BYTES {
                self.window_bytes -= self.windows.pop_front().unwrap().bytes.len();
            }
        }
        Ok(Some(out))
    }

    /// Fetch `[start, end)` of `pack`; `None` if the pack has been removed.
    fn pack_range(
        &mut self,
        pack: Id,
        start: u64,
        end: u64,
        class: Class,
    ) -> Result<Option<Vec<u8>>> {
        if self.read_ahead {
            return self.bulk_range(pack, start, end);
        }
        let range = (start, end - start);
        self.fetch(
            &pack_url(pack, "pack"),
            range.1 as usize,
            Some(range),
            class,
        )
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
        let mut unresolved = vec![];
        for (i, &(id, n)) in wanted.iter().enumerate() {
            if n > MAX_CHUNK as u64 {
                return Err(invalid("chunk length limit"));
            }
            if let Some(b) = self.stash.take(id)
                && check_chunk(id, n, &b).is_ok()
            {
                out[i] = b;
                continue;
            }
            unresolved.push((i, id, n));
        }
        let ids: Vec<_> = unresolved.iter().map(|&(_, id, _)| id).collect();
        for ((i, _, n), loc) in unresolved.into_iter().zip(self.locate_many(&ids)?) {
            if loc.length as u64 != n {
                return Err(invalid("chunk digest/length mismatch"));
            }
            located.push((loc, i));
        }
        let runs = Self::runs(located);
        tracing::debug!(
            "fetch {} chunk(s): {} prefetched, {} range(s) before HTTP batching",
            wanted.len(),
            wanted.len() - runs.iter().map(|r| r.3.len()).sum::<usize>(),
            runs.len()
        );
        let fetched = self.fetch_runs(&runs, Class::Chunk)?;
        for ((_, start, _, members), bytes) in runs.into_iter().zip(fetched) {
            let Some(bytes) = bytes else {
                // Removed by server GC: fall back to individual relocation.
                for (_, i) in members {
                    out[i] = self.data(wanted[i].0, wanted[i].1)?;
                }
                continue;
            };
            if let [(_, i)] = members[..] {
                // A run of one object is exactly that object.
                check_chunk(wanted[i].0, wanted[i].1, &bytes)?;
                out[i] = bytes;
                continue;
            }
            for (loc, i) in members {
                let at = (loc.offset - start) as usize;
                let b = &bytes[at..at + loc.length as usize];
                check_chunk(wanted[i].0, wanted[i].1, b)?;
                out[i] = b.to_vec();
            }
        }
        Ok(out)
    }

    /// Fetch uncached objects with known locations in coalesced ranges, stashing them.
    fn pack_prefetch(&mut self, ids: &[Id]) -> Result<()> {
        if self.bulk {
            // Demand-driven block reads already bring adjacent objects. Fetching all
            // directory children now could evict payload before it is materialized.
            return Ok(());
        }
        let candidates: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| !self.stash.contains(id))
            .take(1024)
            .collect();
        let mut missing = vec![];
        for id in candidates {
            if !self.cache.contains(id)? {
                missing.push(id);
            }
        }
        let locations = self.locate_many(&missing)?;
        let mut located = vec![];
        let mut budget = STASH_BYTES / 2;
        for (i, loc) in locations.into_iter().enumerate() {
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
        let runs = Self::runs(located);
        tracing::debug!(
            "prefetch {} object(s) in {} range request(s)",
            runs.iter().map(|r| r.3.len()).sum::<usize>(),
            runs.len()
        );
        let fetched = self.fetch_runs(&runs, Class::Prefetch)?;
        for ((pack, start, end, _), bytes) in runs.into_iter().zip(fetched) {
            let Some(bytes) = bytes else {
                continue;
            };
            for (id, offset, length) in self.cache.pack_range(pack, start, end)? {
                let at = (offset - start) as usize;
                self.stash
                    .insert(id, bytes[at..at + length as usize].to_vec());
            }
        }
        Ok(())
    }
}

impl Source for UrlSource {
    fn progress(&mut self, event: ProgressEvent) {
        self.progress.record(event);
    }
    fn transfer_mode(&mut self, mode: TransferMode) -> Result<()> {
        let enabled = mode != TransferMode::Selective;
        self.read_ahead =
            mode == TransferMode::FullContent && matches!(self.backend, Backend::Http { .. });
        if enabled == self.bulk {
            return Ok(());
        }
        self.bulk = enabled;
        self.windows.clear();
        self.window_bytes = 0;
        self.spool = BulkSpool::default();
        self.pack_lengths.clear();
        if enabled {
            self.refreshes = 0;
            tracing::debug!(
                "cold sync: compact indexes and {}-byte pack blocks",
                BULK_BLOCK
            );
            if !self.refresh()? {
                return Err(invalid("could not load bulk indexes"));
            }
        }
        Ok(())
    }

    fn pending(&mut self, id: Id) -> Result<()> {
        self.cache.pending(id)
    }

    fn clear_pending(&mut self, id: Id) -> Result<()> {
        self.cache.clear_pending(id)
    }

    fn keep_root(&mut self, root: Root, id: Id) -> Result<()> {
        self.cache.set_root(root, id)
    }

    fn reused_data(&mut self) {
        self.objects_reused += 1;
    }

    fn cached_object(&mut self, id: Id) -> Result<Option<Object>> {
        if !self.cache.contains(id)? {
            return Ok(None);
        }
        match self.cache.object(id) {
            Ok(object) => Ok(Some(object)),
            // The cache is not fully durable: heal a damaged entry by refetching it.
            Err(e) => {
                tracing::warn!(%id, %e, "discarding corrupt cached metadata");
                self.cache.forget_object(id)?;
                Ok(None)
            }
        }
    }

    fn object(&mut self, id: Id) -> Result<Object> {
        if let Some(object) = self.cached_object(id)? {
            self.objects_reused += 1;
            tracing::trace!("object {id}: local metadata cache");
            return Ok(object);
        }
        if let Some(b) = self.stash.take(id) {
            tracing::trace!("object {id}: prefetched");
            return self.cache.import_object(id, &b);
        }
        let b = self.pack_object(id, MAX_METADATA, Class::Metadata)?;
        self.cache.import_object(id, &b)
    }

    fn data(&mut self, id: Id, length: u64) -> Result<Vec<u8>> {
        if length > MAX_CHUNK as u64 {
            return Err(invalid("chunk length limit"));
        }
        let b = match self.stash.take(id) {
            Some(b) => b,
            None => self.pack_object(id, length as usize, Class::Chunk)?,
        };
        check_chunk(id, length, &b)?;
        Ok(b)
    }

    fn data_many(&mut self, wanted: &[(Id, u64)]) -> Result<Vec<Vec<u8>>> {
        self.pack_data_many(wanted)
    }

    fn prefetch(&mut self, ids: &[Id]) {
        if let Err(e) = self.pack_prefetch(ids) {
            // Best effort: the objects are fetched individually when requested.
            tracing::debug!(%e, "prefetch failed");
        }
    }

    fn latest(&mut self) -> Result<Id> {
        parse_ref(&self.get("v1/refs/latest", 65, Class::Metadata)?)
    }

    /// Resolve a public named reference once; callers pin the returned snapshot.
    fn named_target(&mut self, name: &str) -> Result<Id> {
        mersync_store::validate_ref_name(name)?;
        let bytes = self.get(&format!("v1/refs/names/{name}"), 4096, Class::Metadata)?;
        Ok(mersync_store::NamedRef::decode(name, &bytes)?.snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mersync_testkit::overwrite;

    #[test]
    fn stash_reinsert_after_take_keeps_the_new_copy() {
        let mut stash = Stash::default();
        let id = |n: u8| Id([n; 32]);
        let half = vec![0; STASH_BYTES / 2];
        stash.insert(id(1), half.clone());
        assert!(stash.take(id(1)).is_some());
        stash.insert(id(2), half.clone());
        stash.insert(id(1), half.clone());
        // The stale entry for the first copy of 1 must not evict the second copy.
        stash.insert(id(3), vec![0; 1]);
        assert!(stash.contains(&id(1)));
        assert!(!stash.contains(&id(2)));
        // Taken entries are compacted away instead of accumulating.
        for _ in 0..1000 {
            stash.insert(id(4), vec![0; 1]);
            stash.take(id(4));
        }
        assert!(stash.order.len() < 100);
    }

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
        overwrite(&store, data, b"HELLO");
        assert!(source.data(data, 5).is_err());
        assert!(!source.cache.contains(data).unwrap());
        assert_eq!(source.object(snapshot).unwrap(), object);
        assert_eq!(source.metrics().requests, 0);
        assert_eq!(source.metrics().objects_reused, 1);
        source.pending(snapshot).unwrap();
        assert_eq!(
            source.cache.metadata_refs("pending").unwrap(),
            vec![snapshot]
        );
        assert!(!store.root.join("private/pending").exists());

        let bad = store.put_data(b"wrong").unwrap();
        overwrite(&store, bad, b"other");
        assert!(source.data(bad, 5).is_err());
        assert!(!source.cache.contains(bad).unwrap());
        let metadata = store
            .put_object(&Object::Snapshot {
                root: bad,
                params: Default::default(),
                hardlinks: false,
            })
            .unwrap();
        overwrite(&store, metadata, b"invalid");
        assert!(source.object(metadata).is_err());
        assert!(!source.cache.contains(metadata).unwrap());
    }

    #[test]
    fn file_source_reads_packed_stores_and_coalesces_chunks() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path().join("store")).unwrap();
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
        let before = source.metrics().chunk_bytes;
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
        assert_eq!(source.metrics().chunk_bytes - before, 5010);
        assert_eq!(source.cache.known_indexes().unwrap().len(), 1);
        assert_eq!(
            source.cache.metadata_refs("lookup").unwrap(),
            vec![source.lookup_root.unwrap()]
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
