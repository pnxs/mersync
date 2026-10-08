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
                        loop {
                            let mut header = String::new();
                            if reader.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                                break;
                            }
                        }
                        let relative = path.strip_prefix("/feed/").unwrap();
                        assert!(!relative.contains(".."));
                        match fs::read(root.join(relative)) {
                            Ok(bytes) => {
                                write!(stream,"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",bytes.len()).unwrap();
                                if truncate_once.as_ref() == Some(&path) && !truncated {
                                    truncated = true;
                                    let _ = stream.write_all(&bytes[..bytes.len() / 2]);
                                } else {
                                    let _ = stream.write_all(&bytes);
                                }
                                if relative == "v1/refs/latest"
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
    let cache = Store::new(state.join("cache")).unwrap();
    assert!(HttpSource::new(&server.url, cache.clone(), false).is_err());
    let mut http = HttpSource::new(&server.url, cache, true).unwrap();
    let pinned = http.latest().unwrap();
    assert_eq!(pinned, a);
    let out = t.path().join("out");
    sync_snapshot(&mut http, pinned, &state, &out).unwrap();
    assert_eq!(active_root(&out).unwrap(), Some(a));
    assert_eq!(fs::read(out.join("active/big")).unwrap(), original);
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
    let cache = Store::new(state.join("cache")).unwrap();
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
    assert!(!http.cache.path(leaves[0].id).exists());
}
