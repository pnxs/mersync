use mersync_core::{Id, Object, Params};
use mersync_publisher::publish;
use mersync_store::Store;
use mersync_sync::{active_root, export_incremental, sync_snapshot, tree};
use mersync_transport::{Source, UrlSource};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

struct Server {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Server {
    /// Start a local range-capable HTTP server and record requested paths.
    /// Optionally advance the latest ref after reading it or truncate one matching response.
    fn new(root: PathBuf, advance: Option<Id>, truncate_once: Option<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}/feed", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(vec![]));
        let captured = requests.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let worker = thread::spawn(move || {
            let mut truncated = false;
            while !stopping.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream
                            .set_read_timeout(Some(Duration::from_secs(2)))
                            .unwrap();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut request = String::new();
                        reader.read_line(&mut request).unwrap();
                        assert!(request.starts_with("GET "));
                        let path = request.split_whitespace().nth(1).unwrap().to_owned();
                        captured.lock().unwrap().push(path.clone());
                        let mut range = None;
                        loop {
                            let mut header = String::new();
                            if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                                break;
                            }
                            let header = header.to_ascii_lowercase();
                            if let Some(value) = header.trim().strip_prefix("range: bytes=") {
                                range = Some(
                                    value
                                        .split(',')
                                        .map(|r| {
                                            let (a, b) = r.split_once('-').unwrap();
                                            (
                                                a.parse::<usize>().unwrap(),
                                                b.parse::<usize>().unwrap(),
                                            )
                                        })
                                        .collect::<Vec<_>>(),
                                );
                            }
                        }
                        if let Some(ranges) = &range {
                            captured
                                .lock()
                                .unwrap()
                                .last_mut()
                                .unwrap()
                                .push_str(&format!(
                                    "#{}",
                                    ranges
                                        .iter()
                                        .map(|(a, b)| format!("{a}-{b}"))
                                        .collect::<Vec<_>>()
                                        .join(",")
                                ));
                        }
                        let relative = path.strip_prefix("/feed/").unwrap();
                        assert!(!relative.contains(".."));
                        match fs::read(root.join(relative)) {
                            Ok(bytes) => {
                                let mut content_type = String::new();
                                let (status, bytes) = match range {
                                    Some(ranges) if ranges.len() > 1 => {
                                        content_type =
                                            "Content-Type: multipart/byteranges; boundary=test\r\n"
                                                .into();
                                        let mut body = vec![];
                                        for (a, b) in ranges {
                                            write!(
                                                body,
                                                "--test\r\nContent-Range: bytes {a}-{b}/{}\r\n\r\n",
                                                bytes.len()
                                            )
                                            .unwrap();
                                            body.extend_from_slice(&bytes[a..=b]);
                                            body.extend_from_slice(b"\r\n");
                                        }
                                        body.extend_from_slice(b"--test--\r\n");
                                        ("206 Partial Content", body)
                                    }
                                    Some(ranges) => {
                                        let (a, b) = ranges[0];
                                        ("206 Partial Content", bytes[a..=b].to_vec())
                                    }
                                    None => ("200 OK", bytes),
                                };
                                write!(stream,"HTTP/1.1 {status}\r\n{content_type}Content-Length: {}\r\nConnection: close\r\n\r\n",bytes.len()).unwrap();
                                if truncate_once.as_ref() == Some(&path) && !truncated {
                                    truncated = true;
                                    let _ = stream.write_all(&bytes[..bytes.len() / 2]);
                                } else {
                                    let _ = stream.write_all(&bytes);
                                }
                                if relative.ends_with("refs/latest")
                                    && let Some(id) = advance
                                {
                                    fs::write(root.join(relative), format!("{id}\n")).unwrap();
                                }
                            }
                            Err(_) => {
                                write!(stream,"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        });
        Self {
            url,
            requests,
            stop,
            worker: Some(worker),
        }
    }
}
impl Drop for Server {
    /// Signal the test HTTP server to stop and join its worker thread.
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.worker.take().unwrap().join().unwrap();
    }
}
/// Generate deterministic pseudorandom bytes for HTTP transfer tests.
fn data(n: usize) -> Vec<u8> {
    mersync_testkit::pseudo_random(81, n)
}
/// Request path of the pack holding `id`.
fn pack_request(repo: &Store, id: Id) -> String {
    let loc = repo.locate(id).unwrap().unwrap();
    format!("/feed/{}", mersync_store::pack_url(loc.pack, "pack"))
}

/// Check HTTP sync, local chunk reuse, pinned snapshot refs, and retry after a truncated response.
#[test]
fn static_http_sync_incremental_reuse_ref_pinning_and_retry() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir_all(src.join("stable")).unwrap();
    fs::write(src.join("stable/a"), b"same").unwrap();
    fs::hard_link(src.join("stable/a"), src.join("linked-stable")).unwrap();
    let original = data(1024 * 1024);
    fs::write(src.join("big"), &original).unwrap();
    fs::write(src.join("removed"), b"remove").unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let a = publish(&src, &repo, Params::default(), false).unwrap();
    let mut edited = original.clone();
    edited.insert(1024, 17);
    fs::write(src.join("big"), &edited).unwrap();
    fs::remove_file(src.join("removed")).unwrap();
    let b = publish(&src, &repo, Params::default(), false).unwrap();
    fs::write(repo.root.join("v1/refs/latest"), format!("{a}\n")).unwrap();
    // The first range request to A's pack is cut short once.
    let truncated = pack_request(&repo, a);
    let server = Server::new(repo.root.clone(), Some(b), Some(truncated.clone()));
    let state = t.path().join("state");
    let cache = Store::metadata(&state).unwrap();
    assert!(UrlSource::new(&server.url, cache.clone(), false).is_err());
    let mut http = UrlSource::new(&server.url, cache, true).unwrap();
    let pinned = http.latest().unwrap();
    assert_eq!(pinned, a);
    let out = t.path().join("out");
    sync_snapshot(&mut http, pinned, &state, &out).unwrap();
    assert_eq!(active_root(&out).unwrap(), Some(a));
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            fs::metadata(out.join("stable/a")).unwrap().ino(),
            fs::metadata(out.join("linked-stable")).unwrap().ino()
        );
    }
    assert_eq!(fs::read(out.join("big")).unwrap(), original);
    let before = http.metrics.chunk_bytes;
    let package = t.path().join("delta");
    let report = package.join("changes.json");
    export_incremental(&mut http, a, b, &state, &package, &report).unwrap();
    assert_eq!(fs::read(package.join("files/big")).unwrap(), edited);
    assert!(!package.join("files/stable").exists());
    assert!(!package.join("files/removed").exists());
    assert_eq!(active_root(&out).unwrap(), Some(a));
    assert!(http.metrics.chunk_bytes - before < edited.len() as u64 / 2);
    assert!(http.metrics.objects_reused > 0);
    let json: serde_json::Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    assert!(
        json["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["operation"] == "DELETE" && c["path"] == "removed")
    );
    let requests = server.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|p| p.ends_with("refs/latest"))
            .count(),
        1
    );
    let first = requests
        .iter()
        .position(|p| p.starts_with(&truncated))
        .unwrap();
    assert_eq!(
        requests[first],
        requests[first + 1],
        "truncated response retried"
    );
}
/// Check that missing or corrupt remote objects prevent activation and allow a later successful retry.
#[test]
fn missing_and_corrupt_objects_fail_without_activation() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("file"), b"original").unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let root = publish(&src, &repo, Params::default(), false).unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let cache = Store::metadata(&state).unwrap();
    let mut http = UrlSource::new(&server.url, cache, true).unwrap();
    let Object::Snapshot { root: dir, .. } = repo.object(root).unwrap() else {
        panic!()
    };
    let mut local = repo.clone();
    let mut d = tree::Directory::new(&mut local, dir).unwrap();
    let entry = d.next(&mut local).unwrap().unwrap();
    let Object::File {
        tree: Some(chunks), ..
    } = repo.object(entry.id).unwrap()
    else {
        panic!()
    };
    let Object::ChunkListNode { leaves, .. } = repo.object(chunks).unwrap() else {
        panic!()
    };
    let original = mersync_testkit::overwrite(&repo, leaves[0].id, b"X");
    let out = t.path().join("out");
    assert!(sync_snapshot(&mut http, root, &state, &out).is_err());
    assert_eq!(active_root(&out).unwrap(), None);
    assert!(
        http.object(Id([255; 32]))
            .unwrap_err()
            .to_string()
            .contains("not in any listed pack")
    );
    assert!(!http.cache.contains(leaves[0].id).unwrap());
    assert_eq!(http.cache.metadata_refs("pending").unwrap(), vec![root]);
    assert!(mersync_sync::gc::collect(&http.cache, false).is_err());
    mersync_testkit::overwrite(&repo, leaves[0].id, &original);
    sync_snapshot(&mut http, root, &state, &out).unwrap();
    assert!(http.cache.metadata_refs("pending").unwrap().is_empty());
    assert_eq!(fs::read(out.join("file")).unwrap(), b"original");
}

/// Collect a test file's chunk references in file order across its chunk tree.
fn chunk_leaves(repo: &Store, file: Id) -> Vec<mersync_core::Chunk> {
    let Object::File {
        tree: Some(chunks), ..
    } = repo.object(file).unwrap()
    else {
        panic!()
    };
    let mut leaves = vec![];
    tree::chunks(&mut repo.clone(), chunks, |_, id, length| {
        leaves.push(mersync_core::Chunk { id, length });
        Ok(())
    })
    .unwrap();
    leaves
}
/// Check batched HTTP ranges, metadata prefetching, and refreshed locations after server GC.
#[test]
fn coalesced_ranges_prefetch_and_relocation_after_server_gc() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir_all(src.join("dir")).unwrap();
    let original = data(4 * 1024 * 1024);
    fs::write(src.join("big"), &original).unwrap();
    for i in 0..20 {
        fs::write(src.join(format!("dir/{i}")), format!("small {i}")).unwrap();
    }
    fs::hard_link(src.join("dir/0"), src.join("alias")).unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let a = publish(&src, &repo, Params::default(), false).unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let mut http = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    assert_eq!(http.latest().unwrap(), a);
    let out = t.path().join("out");
    sync_snapshot(&mut http, a, &state, &out).unwrap();
    assert_eq!(fs::read(out.join("big")).unwrap(), original);
    assert_eq!(fs::read(out.join("alias")).unwrap(), b"small 0");
    let big = {
        let Object::Snapshot { root, .. } = repo.object(a).unwrap() else {
            panic!()
        };
        let mut local = repo.clone();
        let mut d = tree::Directory::new(&mut local, root).unwrap();
        let mut big = None;
        while let Some(e) = d.next(&mut local).unwrap() {
            if e.name == "big" {
                big = Some(e.id);
            }
        }
        big.unwrap()
    };
    let chunks = chunk_leaves(&repo, big).len();
    {
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.iter().filter(|p| p.ends_with(".idx")).count(), 1);
        assert!(!requests.iter().any(|p| p.ends_with(".lix")));
        // The big file's chunks are contiguous in the pack: one range request.
        let ranges = requests.iter().filter(|p| p.contains(".pack#")).count();
        let metadata = http.metrics.objects_reused;
        assert!(chunks > 30, "{chunks}");
        // Directory children are prefetched together and the big file's chunks
        // take one request, instead of one request per object.
        assert!(ranges <= 16, "{ranges} range requests; {metadata} reused");
        assert!(
            requests.iter().any(|p| p.contains(".pack#") && {
                let (a, b) = p.rsplit_once('#').unwrap().1.split_once('-').unwrap();
                b.parse::<u64>().unwrap() - a.parse::<u64>().unwrap() + 1 >= original.len() as u64
            }),
            "a single request covers the whole large file"
        );
    }

    // B edits one chunk; incremental export fetches little.
    let mut edited = original.clone();
    edited.insert(1024, 17);
    fs::write(src.join("big"), &edited).unwrap();
    fs::remove_file(src.join("dir/5")).unwrap();
    let b = publish(&src, &repo, Params::default(), false).unwrap();
    assert_eq!(repo.pack_list().unwrap().len(), 2);
    let before = http.metrics.chunk_bytes;
    let package = t.path().join("delta");
    export_incremental(
        &mut http,
        a,
        b,
        &state,
        &package,
        &package.join("changes.json"),
    )
    .unwrap();
    assert_eq!(fs::read(package.join("files/big")).unwrap(), edited);
    assert!(http.metrics.chunk_bytes - before < edited.len() as u64 / 2);

    // Server GC rewrites packs; a client with stale cached locations relocates.
    let c = publish(&src, &repo, Params::default(), true).unwrap();
    fs::remove_file(repo.root.join("private/retained").join(a.to_string())).unwrap();
    fs::remove_file(repo.root.join("private/retained").join(b.to_string())).unwrap();
    let removed = mersync_sync::gc::collect(&repo, false).unwrap();
    assert!(removed.objects > 0);
    assert!(repo.object(a).is_err());
    let mut http = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    let stale = http.cache.metadata_refs("lookup").unwrap();
    let (_, current) = mersync_store::parse_lookup_ref(
        &fs::read(repo.root.join(mersync_store::LOOKUP_REF)).unwrap(),
    )
    .unwrap();
    assert_ne!(stale, vec![current]);
    sync_snapshot(&mut http, c, &state, &out).unwrap();
    assert_eq!(active_root(&out).unwrap(), Some(c));
    assert_eq!(fs::read(out.join("big")).unwrap(), edited);
    assert_eq!(http.cache.metadata_refs("lookup").unwrap(), vec![current]);
}

/// A cold lookup must transfer bounded pages, independent of the full index size.
#[test]
fn selective_lookup_requires_valid_lookup_and_avoids_unrelated_indexes() {
    let t = tempfile::tempdir().unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let guard = repo.writer_lock().unwrap();
    let batch = repo.publication_batch().unwrap();
    let mut wanted = None;
    for n in 0..12000u64 {
        let bytes = n.to_be_bytes();
        let id = batch.put_data(&bytes).unwrap();
        if n == 123 {
            wanted = Some((id, bytes));
        }
    }
    batch.flush_publication().unwrap();
    drop(guard);
    let (id, bytes) = wanted.unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let mut http = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    assert_eq!(http.data(id, 8).unwrap(), bytes);
    assert!(
        http.metrics.metadata_bytes < 32 * 1024,
        "{} metadata bytes",
        http.metrics.metadata_bytes
    );
    {
        let requests = server.requests.lock().unwrap();
        assert!(requests.len() <= 5, "{requests:?}");
        assert!(requests.iter().any(|p| p.ends_with("refs/lookup")));
        assert!(
            !requests
                .iter()
                .any(|p| p.ends_with(".idx") || p.ends_with("refs/indexes"))
        );
    }
    // Location caches persist: another process needs only the pack range.
    let mut warm = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    assert_eq!(warm.data(id, 8).unwrap(), bytes);
    assert_eq!(warm.metrics.metadata_bytes, 0);
    assert_eq!(warm.metrics.requests, 1);
    // Missing lookup metadata must fail, even when complete indexes are available.
    let reference = fs::read(repo.root.join(mersync_store::LOOKUP_REF)).unwrap();
    fs::remove_file(repo.root.join(mersync_store::LOOKUP_REF)).unwrap();
    let mut missing = UrlSource::new(
        &server.url,
        Store::metadata(t.path().join("missing")).unwrap(),
        true,
    )
    .unwrap();
    assert!(missing.data(id, 8).is_err());
    assert!(
        !server
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.ends_with(".idx"))
    );
    // Advertised malformed lookup metadata is never silently bypassed.
    fs::write(repo.root.join(mersync_store::LOOKUP_REF), b"bad").unwrap();
    let mut corrupt = UrlSource::new(
        &server.url,
        Store::metadata(t.path().join("corrupt")).unwrap(),
        true,
    )
    .unwrap();
    assert!(corrupt.data(id, 8).is_err());
    let (_, root) = mersync_store::parse_lookup_ref(&reference).unwrap();
    fs::write(repo.root.join(mersync_store::LOOKUP_REF), reference).unwrap();
    // Flat pages are not an alternate protocol path.
    let flat = format!("v1/lookup/{root}.lix");
    fs::rename(
        repo.root.join(mersync_store::lookup_url(root)),
        repo.root.join(&flat),
    )
    .unwrap();
    let mut missing_page = UrlSource::new(
        &server.url,
        Store::metadata(t.path().join("missing-page")).unwrap(),
        true,
    )
    .unwrap();
    assert!(missing_page.data(id, 8).is_err());
    assert!(
        !server
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.ends_with(&flat))
    );
}

/// Cold installs share pack blocks across thousands of files, while updates stay selective.
#[test]
fn cold_sync_batches_across_files_and_incremental_sync_stays_small() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir(&src).unwrap();
    let template = data(40 * 1024);
    for dir in 0..20 {
        let path = src.join(format!("dir-{dir:02}"));
        fs::create_dir(&path).unwrap();
        for file in 0..100u64 {
            let mut bytes = template.clone();
            let mut seed = dir * 100 + file + 1;
            for byte in &mut bytes {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                *byte ^= seed as u8;
            }
            fs::write(path.join(format!("file-{file:03}")), bytes).unwrap();
        }
    }
    let repo = Store::new(t.path().join("repo")).unwrap();
    let a = publish(&src, &repo, Params::default(), false).unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let out = t.path().join("out");
    let mut http = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    let result = sync_snapshot(&mut http, a, &state, &out).unwrap();
    assert_eq!(result.changed_files, 2000);
    for dir in 0..20 {
        for file in 0..100 {
            let path = format!("dir-{dir:02}/file-{file:03}");
            assert_eq!(
                fs::read(out.join(&path)).unwrap(),
                fs::read(src.join(path)).unwrap()
            );
        }
    }
    let cold_requests = http.metrics.requests;
    let cold_bytes =
        http.metrics.metadata_bytes + http.metrics.chunk_bytes + http.metrics.prefetch_bytes;
    assert!(
        cold_requests < 50,
        "{cold_requests} requests for 2000 files"
    );
    assert!(
        cold_bytes < 100 * 1024 * 1024,
        "{cold_bytes} bytes for 78 MiB of files"
    );
    assert!(
        !server
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|p| p.ends_with(".lix"))
    );
    eprintln!("cold sync: {cold_requests} requests, {cold_bytes} bytes, 2000 files");
    fs::write(src.join("dir-10/file-050"), b"small update").unwrap();
    let b = publish(&src, &repo, Params::default(), false).unwrap();
    let mut http = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    let before = server.requests.lock().unwrap().len();
    sync_snapshot(&mut http, b, &state, &out).unwrap();
    assert_eq!(
        fs::read(out.join("dir-10/file-050")).unwrap(),
        b"small update"
    );
    let bytes =
        http.metrics.metadata_bytes + http.metrics.chunk_bytes + http.metrics.prefetch_bytes;
    assert!(bytes < 256 * 1024, "{bytes} incremental bytes");
    let requests = server.requests.lock().unwrap();
    assert!(!requests[before..].iter().any(|p| p.ends_with(".idx")));
    eprintln!(
        "incremental sync: {} requests, {bytes} bytes",
        http.metrics.requests
    );
}

/// An interrupted cold HTTP install resumes cached payload without fetching it
/// again through speculative pack blocks, and removes the cache after activation.
#[test]
fn interrupted_http_sync_resumes_completed_download_batches() {
    use mersync_transport::{Progress, TransferMode};
    struct Interrupt {
        inner: UrlSource,
        batches: usize,
    }
    impl Source for Interrupt {
        fn object(&mut self, id: Id) -> mersync_core::Result<Object> {
            self.inner.object(id)
        }
        fn latest(&mut self) -> mersync_core::Result<Id> {
            self.inner.latest()
        }
        fn data(&mut self, id: Id, n: u64) -> mersync_core::Result<Vec<u8>> {
            self.inner.data(id, n)
        }
        fn data_many(&mut self, ids: &[(Id, u64)]) -> mersync_core::Result<Vec<Vec<u8>>> {
            self.batches += 1;
            if self.batches == 2 {
                return Err(mersync_core::invalid("test interruption"));
            }
            self.inner.data_many(ids)
        }
        fn transfer_mode(&mut self, mode: TransferMode) -> mersync_core::Result<()> {
            self.inner.transfer_mode(mode)
        }
        fn pending(&mut self, id: Id) -> mersync_core::Result<()> {
            self.inner.pending(id)
        }
        fn clear_pending(&mut self, id: Id) -> mersync_core::Result<()> {
            self.inner.clear_pending(id)
        }
        fn keep_root(&mut self, root: mersync_store::Root, id: Id) -> mersync_core::Result<()> {
            self.inner.keep_root(root, id)
        }
    }
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("src");
    fs::create_dir(&src).unwrap();
    let bytes = data(20 * 1024 * 1024);
    fs::write(src.join("large"), &bytes).unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let target = publish(&src, &repo, Params::default(), false).unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let out = t.path().join("out");
    let mut first = Interrupt {
        inner: UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap(),
        batches: 0,
    };
    assert!(
        sync_snapshot(&mut first, target, &state, &out)
            .unwrap_err()
            .to_string()
            .contains("test interruption")
    );
    assert_eq!(active_root(&out).unwrap(), None);
    drop(first);
    let progress = Progress::default();
    let mut resumed = UrlSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    resumed.observe_progress(progress.clone());
    sync_snapshot(&mut resumed, target, &state, &out).unwrap();
    assert!(progress.snapshot().resumed_bytes >= 8 * 1024 * 1024);
    assert!(resumed.metrics.chunk_bytes < 13 * 1024 * 1024);
    assert_eq!(resumed.metrics.prefetch_bytes, 0);
    assert_eq!(fs::read(out.join("large")).unwrap(), bytes);
    assert_eq!(active_root(&out).unwrap(), Some(target));
    assert!(!state.join("downloads.db").exists());
    assert!(resumed.cache.metadata_refs("pending").unwrap().is_empty());
}
