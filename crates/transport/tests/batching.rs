use mersync_store::Store;
use mersync_transport::{AuthConfig, Source, UrlSource};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// Exercise real TLS/ALPN HTTP/2, overlapping streams on one connection,
/// deduplicated lookup pages, multipart slicing, and single-range fallback.
#[test]
fn http2_batches_lookup_and_sparse_pack_ranges() {
    let t = tempfile::tempdir().unwrap();
    let repo = Store::new(t.path().join("repo")).unwrap();
    let batch = repo.publication_batch().unwrap();
    let mut wanted = vec![];
    for n in 0..6000u64 {
        let mut bytes = vec![0u8; 64];
        bytes[..8].copy_from_slice(&n.to_be_bytes());
        let id = batch.put_data(&bytes).unwrap();
        if n % 400 == 0 {
            wanted.push((id, bytes));
        }
    }
    batch.flush_publication().unwrap();
    for fallback in [0, 1, 2] {
        let connections = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(vec![]));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop, stopping) = tokio::sync::oneshot::channel::<()>();
        let root = repo.root.clone();
        let (c, a, p, paths) = (
            connections.clone(),
            active.clone(),
            peak.clone(),
            seen.clone(),
        );
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let mut config = rustls::ServerConfig::builder().with_no_client_auth().with_single_cert(
                    vec![CertificateDer::from_pem_file(fixture("server.pem")).unwrap()],
                    PrivateKeyDer::from_pem_file(fixture("server.key")).unwrap()).unwrap();
                config.alpn_protocols = vec![b"h2".to_vec()];
                let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let server = tokio::spawn(async move {
                    loop {
                        let (socket, _) = listener.accept().await.unwrap();
                        c.fetch_add(1, Ordering::SeqCst);
                        let (acceptor, root, active, peak, paths) = (acceptor.clone(), root.clone(), a.clone(), p.clone(), paths.clone());
                        tokio::spawn(async move {
                            let socket = acceptor.accept(socket).await.unwrap();
                            let mut connection = h2::server::handshake(socket).await.unwrap();
                            while let Some(request) = connection.accept().await {
                                let (request, mut respond) = request.unwrap();
                                let path = request.uri().path().trim_start_matches('/').to_owned();
                                let range = request.headers().get("range").map(|v| v.to_str().unwrap().to_owned());
                                paths.lock().unwrap().push((path.clone(), range.clone()));
                                let (root, active, peak) = (root.clone(), active.clone(), peak.clone());
                                tokio::spawn(async move {
                                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                                    peak.fetch_max(now, Ordering::SeqCst);
                                    tokio::time::sleep(Duration::from_millis(20)).await;
                                    let bytes = std::fs::read(root.join(path)).unwrap();
                                    let mut response = http::Response::builder();
                                    let body = if let Some(range) = range {
                                        let ranges: Vec<(usize, usize)> = range.strip_prefix("bytes=").unwrap().split(',').map(|r| {
                                            let (a,b) = r.split_once('-').unwrap();
                                            (a.parse().unwrap(), b.parse().unwrap())
                                        }).collect();
                                        if ranges.len() > 1 && fallback != 0 {
                                            response = response.status(if fallback == 1 { 400 } else { 200 });
                                            vec![]
                                        } else if ranges.len() > 1 {
                                            response = response.status(206).header("content-type", "multipart/byteranges; boundary=batch");
                                            let mut out = vec![];
                                            // Servers are allowed to reorder multipart responses.
                                            for (a,b) in ranges.into_iter().rev() {
                                                out.extend_from_slice(format!("--batch\r\nContent-Range: bytes {a}-{b}/{}\r\n\r\n", bytes.len()).as_bytes());
                                                out.extend_from_slice(&bytes[a..=b]);
                                                out.extend_from_slice(b"\r\n");
                                            }
                                            out.extend_from_slice(b"--batch--\r\n");
                                            out
                                        } else {
                                            response = response.status(206);
                                            bytes[ranges[0].0..=ranges[0].1].to_vec()
                                        }
                                    } else { bytes };
                                    let response = response.header("content-length", body.len()).body(()).unwrap();
                                    let mut send = respond.send_response(response, false).unwrap();
                                    send.send_data(bytes::Bytes::from(body), true).unwrap();
                                    active.fetch_sub(1, Ordering::SeqCst);
                                });
                            }
                        });
                    }
                });
                let _ = stopping.await;
                server.abort();
            });
        });
        let cache = Store::metadata(t.path().join(format!("cache-{fallback}"))).unwrap();
        let auth = AuthConfig {
            ca_cert: Some(fixture("ca.pem")),
            ..Default::default()
        };
        let mut source =
            UrlSource::with_auth(&format!("https://localhost:{port}"), cache, false, &auth)
                .unwrap();
        let progress = mersync_transport::Progress::default();
        source.observe_progress(progress.clone());
        // Establish one pooled HTTP/2 connection before the parallel wave.
        assert_eq!(source.data(wanted[0].0, 64).unwrap(), wanted[0].1);
        let ids: Vec<_> = wanted.iter().map(|(id, _)| (*id, 64)).collect();
        let actual = source.data_many(&ids).unwrap();
        assert_eq!(
            actual,
            wanted.iter().map(|(_, b)| b.clone()).collect::<Vec<_>>()
        );
        assert_eq!(progress.snapshot().requests, source.metrics.requests);
        assert_eq!(
            progress.snapshot().transferred_bytes(),
            source.metrics.chunk_bytes
                + source.metrics.metadata_bytes
                + source.metrics.prefetch_bytes
        );
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        assert!(
            peak.load(Ordering::SeqCst) > 1,
            "lookup requests must overlap"
        );
        assert!(source.metrics.max_in_flight > 1);
        eprintln!(
            "HTTP/2 mode {fallback}: {} requests, peak {} overlapping streams, one connection",
            source.metrics.requests,
            peak.load(Ordering::SeqCst)
        );
        let requests = seen.lock().unwrap();
        let pages: Vec<_> = requests
            .iter()
            .filter(|(p, _)| p.ends_with(".lix"))
            .map(|(p, _)| p)
            .collect();
        assert_eq!(
            pages.len(),
            pages
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        );
        assert!(
            requests
                .iter()
                .any(|(_, r)| r.as_ref().is_some_and(|r| r.contains(',')))
        );
        drop(requests);
        drop(source);
        stop.send(()).unwrap();
        worker.join().unwrap();
    }
}

#[test]
fn progress_counts_bytes_before_a_response_finishes() {
    use std::io::{BufRead, BufReader, Write};
    use std::sync::mpsc;
    let t = tempfile::tempdir().unwrap();
    let bytes = vec![42u8; 128 * 1024];
    let id = mersync_core::data_id(&bytes);
    let pack = mersync_core::Id([7; 32]);
    let cache = Store::metadata(t.path().join("cache")).unwrap();
    cache
        .add_index(
            pack,
            &mersync_store::PackIndex {
                packs: Default::default(),
                entries: vec![(
                    id,
                    mersync_store::Location {
                        pack,
                        offset: 0,
                        length: bytes.len() as u32,
                    },
                )],
            },
        )
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (sent, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line == "\r\n" {
                break;
            }
        }
        write!(
            stream,
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            bytes.len()
        )
        .unwrap();
        stream.write_all(&bytes[..65536]).unwrap();
        stream.flush().unwrap();
        sent.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(5)).unwrap();
        stream.write_all(&bytes[65536..]).unwrap();
    });
    let progress = mersync_transport::Progress::default();
    let mut source = UrlSource::new(&url, cache, true).unwrap();
    source.observe_progress(progress.clone());
    let client = std::thread::spawn(move || source.data(id, 128 * 1024).unwrap());
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while progress.snapshot().transferred_bytes() < 65536 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let partial = progress.snapshot();
    release.send(()).unwrap();
    assert_eq!(client.join().unwrap().len(), 128 * 1024);
    server.join().unwrap();
    assert_eq!(
        partial.transferred_bytes(),
        65536,
        "must report an unfinished response"
    );
    assert_eq!(partial.requests, 1);
    assert_eq!(progress.snapshot().transferred_bytes(), 128 * 1024);
}
