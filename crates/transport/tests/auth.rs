use mersync_store::Store;
use mersync_transport::{AuthConfig, Source, UrlSource};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}
trait Connection: Read + Write {}
impl<T: Read + Write> Connection for T {}

struct Server {
    url: String,
    seen: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Server {
    fn new(tls: bool, auth: Option<String>, redirect: Option<String>) -> Self {
        let config = tls.then(|| {
            let mut roots = rustls::RootCertStore::empty();
            roots
                .add(CertificateDer::from_pem_file(fixture("ca.pem")).unwrap())
                .unwrap();
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .unwrap();
            Arc::new(
                rustls::ServerConfig::builder()
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(
                        vec![CertificateDer::from_pem_file(fixture("server.pem")).unwrap()],
                        PrivateKeyDer::from_pem_file(fixture("server.key")).unwrap(),
                    )
                    .unwrap(),
            )
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("{}://localhost:{port}", if tls { "https" } else { "http" });
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = seen.clone();
        let worker = thread::spawn(move || {
            while !stopping.load(Ordering::Relaxed) {
                let (stream, _) = match listener.accept() {
                    Ok(s) => s,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(e) => panic!("{e}"),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let stream: Box<dyn Connection> = if let Some(config) = &config {
                    Box::new(rustls::StreamOwned::new(
                        rustls::ServerConnection::new(config.clone()).unwrap(),
                        stream,
                    ))
                } else {
                    Box::new(stream)
                };
                let mut reader = BufReader::new(stream);
                let mut request = String::new();
                if reader.read_line(&mut request).is_err() || request.is_empty() {
                    continue;
                }
                let mut authorization = None;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = line.split_once(':')
                        && key.eq_ignore_ascii_case("authorization")
                    {
                        authorization = Some(value.trim().to_owned());
                    }
                }
                requests.lock().unwrap().push(request.clone());
                let response = if authorization != auth {
                    "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_owned()
                } else if request.contains("/v1/refs/latest") && redirect.is_some() {
                    format!(
                        "HTTP/1.1 302 Found\r\nLocation: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        redirect.as_ref().unwrap()
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: 65\r\nConnection: close\r\n\r\n{}\n",
                        "12".repeat(32)
                    )
                };
                let _ = reader.get_mut().write_all(response.as_bytes());
                let _ = reader.get_mut().flush();
            }
        });
        Self {
            url,
            seen,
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
fn latest(url: &str, auth: &AuthConfig) -> mersync_core::Result<mersync_core::Id> {
    let tmp = tempfile::tempdir().unwrap();
    UrlSource::with_auth(url, Store::metadata(tmp.path()).unwrap(), true, auth)?.latest()
}

#[test]
fn basic_and_bearer_credentials_and_redirects() {
    let tmp = tempfile::tempdir().unwrap();
    let password = tmp.path().join("password");
    std::fs::write(&password, b"secret\n").unwrap();
    let basic = AuthConfig {
        username: Some("user".into()),
        password_file: Some(password),
        ..Default::default()
    };
    let server = Server::new(
        false,
        Some("Basic dXNlcjpzZWNyZXQ=".into()),
        Some("/redirected/latest".into()),
    );
    assert!(latest(&server.url, &basic).is_ok());
    assert_eq!(server.seen.lock().unwrap().len(), 2);
    assert!(latest(&server.url, &AuthConfig::default()).is_err());

    let token = tmp.path().join("token");
    std::fs::write(&token, b"private-token\r\n").unwrap();
    let bearer = AuthConfig {
        bearer_token_file: Some(token),
        ..Default::default()
    };
    let server = Server::new(false, Some("Bearer private-token".into()), None);
    assert!(latest(&server.url, &bearer).is_ok());

    let other = Server::new(false, None, None);
    let redirect = Server::new(
        false,
        Some("Bearer private-token".into()),
        Some(format!("{}/latest", other.url)),
    );
    assert!(latest(&redirect.url, &bearer).is_err());
    assert!(other.seen.lock().unwrap().is_empty());
}

#[test]
fn mutual_tls_requires_client_identity_and_trusted_server() {
    let server = Server::new(true, None, None);
    let auth = AuthConfig {
        client_cert: Some(fixture("client.pem")),
        client_key: Some(fixture("client.key")),
        ca_cert: Some(fixture("ca.pem")),
        ..Default::default()
    };
    assert!(latest(&server.url, &auth).is_ok());
    let without_client = AuthConfig {
        ca_cert: auth.ca_cert.clone(),
        ..Default::default()
    };
    assert!(latest(&server.url, &without_client).is_err());
    let without_ca = AuthConfig {
        ca_cert: None,
        ..auth.clone()
    };
    assert!(latest(&server.url, &without_ca).is_err());
    assert!(latest(&server.url.replace("localhost", "127.0.0.1"), &auth).is_err());
    assert_eq!(server.seen.lock().unwrap().len(), 1);
}

#[test]
fn invalid_authentication_is_rejected_without_exposing_secrets() {
    let tmp = tempfile::tempdir().unwrap();
    let token = tmp.path().join("token");
    std::fs::write(&token, b"secret-token\ninjected-header").unwrap();
    let auth = AuthConfig {
        bearer_token_file: Some(token.clone()),
        ..Default::default()
    };
    let error = match UrlSource::with_auth(
        "https://localhost",
        Store::metadata(tmp.path().join("state")).unwrap(),
        false,
        &auth,
    ) {
        Ok(_) => panic!("invalid token accepted"),
        Err(e) => e.to_string(),
    };
    assert!(!error.contains("secret-token"));
    assert!(error.contains("bearer token"));
    let conflict = AuthConfig {
        username: Some("user".into()),
        password_file: Some(token),
        ..auth
    };
    assert!(conflict.validate().is_err());
    let cert_only = AuthConfig {
        client_cert: Some(fixture("client.pem")),
        ..Default::default()
    };
    assert!(cert_only.validate().is_err());
    assert!(
        mersync_transport::check_url_with_auth(
            "http://localhost",
            true,
            &AuthConfig {
                ca_cert: Some(fixture("ca.pem")),
                ..Default::default()
            }
        )
        .is_err()
    );
}
