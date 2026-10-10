use mersync_core::{Id, Object, Params};
use mersync_publisher::publish;
use mersync_store::Store;
use mersync_sync::{active_root, export_incremental, sync_snapshot, tree};
use mersync_transport::{HttpSource, Source};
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
                            if let Some((a, b)) = header
                                .trim()
                                .strip_prefix("range: bytes=")
                                .and_then(|r| r.split_once('-'))
                            {
                                range = Some((
                                    a.parse::<usize>().unwrap(),
                                    b.parse::<usize>().unwrap(),
                                ));
                            }
                        }
                        if let Some((a, b)) = range {
                            captured
                                .lock()
                                .unwrap()
                                .last_mut()
                                .unwrap()
                                .push_str(&format!("#{a}-{b}"));
                        }
                        let relative = path.strip_prefix("/feed/").unwrap();
                        assert!(!relative.contains(".."));
                        match fs::read(root.join(relative)) {
                            Ok(bytes) => {
                                let (status, bytes) = match range {
                                    Some((a, b)) => ("206 Partial Content", bytes[a..=b].to_vec()),
                                    None => ("200 OK", bytes),
                                };
                                write!(stream,"HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",bytes.len()).unwrap();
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
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.worker.take().unwrap().join().unwrap();
    }
}
fn data(n: usize) -> Vec<u8> {
    let mut s = 81u64;
    (0..n)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s as u8
        })
        .collect()
}
fn object_path(id: Id) -> String {
    let h = id.to_string();
    format!("/feed/v1/objects/{}/{}", &h[..2], &h[2..])
}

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
    let server = Server::new(repo.root.clone(), Some(b), Some(object_path(a)));
    let state = t.path().join("state");
    let cache = Store::metadata(&state).unwrap();
    assert!(HttpSource::new(&server.url, cache.clone(), false).is_err());
    let mut http = HttpSource::new(&server.url, cache, true).unwrap();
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
    assert_eq!(requests.iter().filter(|p| **p == object_path(a)).count(), 2);
}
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
    let mut http = HttpSource::new(&server.url, cache, true).unwrap();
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
    fs::write(repo.path(leaves[0].id), b"modified").unwrap();
    let out = t.path().join("out");
    assert!(sync_snapshot(&mut http, root, &state, &out).is_err());
    assert_eq!(active_root(&out).unwrap(), None);
    assert!(
        http.object(Id([255; 32]))
            .unwrap_err()
            .to_string()
            .contains("404")
    );
    assert!(!http.cache.contains(leaves[0].id).unwrap());
    assert_eq!(http.cache.metadata_refs("pending").unwrap(), vec![root]);
    assert!(mersync_sync::gc::collect(&http.cache, false).is_err());
    fs::write(repo.path(leaves[0].id), b"original").unwrap();
    sync_snapshot(&mut http, root, &state, &out).unwrap();
    assert!(http.cache.metadata_refs("pending").unwrap().is_empty());
    assert_eq!(fs::read(out.join("file")).unwrap(), b"original");
}

fn chunk_leaves(repo: &Store, file: Id) -> Vec<mersync_core::Chunk> {
    let Object::File {
        tree: Some(chunks), ..
    } = repo.object(file).unwrap()
    else {
        panic!()
    };
    let Object::ChunkListNode { leaves, .. } = repo.object(chunks).unwrap() else {
        panic!()
    };
    leaves
}
fn corrupt_pack_byte(repo: &Store, id: Id) -> (std::path::PathBuf, u64, u8) {
    let loc = repo.locate(id).unwrap().unwrap();
    let path = repo.root.join(mersync_store::pack_url(loc.pack, "pack"));
    let mut bytes = fs::read(&path).unwrap();
    let old = bytes[loc.offset as usize];
    bytes[loc.offset as usize] ^= 0xff;
    fs::write(&path, bytes).unwrap();
    (path, loc.offset, old)
}
#[test]
fn packed_store_syncs_with_coalesced_ranges_survives_gc_and_detects_corruption() {
    use mersync_store::Format;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir_all(src.join("dir")).unwrap();
    let original = data(4 * 1024 * 1024);
    fs::write(src.join("big"), &original).unwrap();
    for i in 0..20 {
        fs::write(src.join(format!("dir/{i}")), format!("small {i}")).unwrap();
    }
    fs::hard_link(src.join("dir/0"), src.join("alias")).unwrap();
    let repo = Store::create(t.path().join("repo"), Format::V2).unwrap();
    let a = publish(&src, &repo, Params::default(), false).unwrap();
    let server = Server::new(repo.root.clone(), None, None);
    let state = t.path().join("state");
    let mut http = HttpSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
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
        assert!(requests.iter().all(|p| !p.contains("/v1/")));
        assert_eq!(requests.iter().filter(|p| p.ends_with(".idx")).count(), 1);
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
    let mut http = HttpSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    let stale = http.cache.known_indexes().unwrap();
    assert!(!stale.is_subset(&repo.index_list().unwrap()));
    sync_snapshot(&mut http, c, &state, &out).unwrap();
    assert_eq!(active_root(&out).unwrap(), Some(c));
    assert_eq!(fs::read(out.join("big")).unwrap(), edited);
    assert_eq!(
        http.cache.known_indexes().unwrap(),
        repo.index_list().unwrap()
    );

    // A corrupted chunk inside a pack is detected and nothing is activated.
    let leaf = chunk_leaves(&repo, {
        let Object::Snapshot { root, .. } = repo.object(c).unwrap() else {
            panic!()
        };
        let mut local = repo.clone();
        let mut d = tree::Directory::new(&mut local, root).unwrap();
        loop {
            let e = d.next(&mut local).unwrap().unwrap();
            if e.name == "big" {
                break e.id;
            }
        }
    })[0]
        .clone();
    let (path, offset, old) = corrupt_pack_byte(&repo, leaf.id);
    let state2 = t.path().join("state2");
    let out2 = t.path().join("out2");
    let mut fresh = HttpSource::new(&server.url, Store::metadata(&state2).unwrap(), true).unwrap();
    assert!(sync_snapshot(&mut fresh, c, &state2, &out2).is_err());
    assert_eq!(active_root(&out2).unwrap(), None);
    let mut bytes = fs::read(&path).unwrap();
    bytes[offset as usize] = old;
    fs::write(&path, bytes).unwrap();
    sync_snapshot(&mut fresh, c, &state2, &out2).unwrap();
    assert_eq!(fs::read(out2.join("big")).unwrap(), edited);
    assert!(
        fresh
            .object(Id([255; 32]))
            .unwrap_err()
            .to_string()
            .contains("not in any listed pack")
    );
}
#[test]
fn packed_latest_is_pinned_when_it_advances_mid_sync() {
    use mersync_store::Format;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("f"), b"one").unwrap();
    let repo = Store::create(t.path().join("repo"), Format::V2).unwrap();
    let a = publish(&src, &repo, Params::default(), false).unwrap();
    fs::write(src.join("f"), b"two").unwrap();
    let b = publish(&src, &repo, Params::default(), false).unwrap();
    fs::write(repo.root.join("v2/refs/latest"), format!("{a}\n")).unwrap();
    let server = Server::new(repo.root.clone(), Some(b), None);
    let state = t.path().join("state");
    let mut http = HttpSource::new(&server.url, Store::metadata(&state).unwrap(), true).unwrap();
    let pinned = http.latest().unwrap();
    assert_eq!(pinned, a);
    let out = t.path().join("out");
    sync_snapshot(&mut http, pinned, &state, &out).unwrap();
    assert_eq!(fs::read(out.join("f")).unwrap(), b"one");
    assert_eq!(repo.latest().unwrap(), b);
}
