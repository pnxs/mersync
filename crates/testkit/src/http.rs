//! A minimal HTTP/1.1 test server: one request per connection, answered by a handler.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

/// A request received by `HttpServer`.
#[derive(Clone, Debug)]
pub struct Request {
    /// The request line, e.g. `GET /path HTTP/1.1`.
    pub line: String,
    pub path: String,
    /// Header names in lowercase, with trimmed values.
    pub headers: Vec<(String, String)>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// Requested byte ranges as inclusive `(first, last)` offsets.
    pub fn ranges(&self) -> Option<Vec<(usize, usize)>> {
        let spec = self.header("range")?.strip_prefix("bytes=")?;
        spec.split(',')
            .map(|r| {
                let (a, b) = r.trim().split_once('-')?;
                Some((a.parse().ok()?, b.parse().ok()?))
            })
            .collect()
    }
}

pub struct Response {
    pub status: &'static str,
    /// Extra header lines without line endings.
    pub headers: Vec<String>,
    pub body: Vec<u8>,
    /// Send only this many body bytes after announcing the full length.
    pub truncate: Option<usize>,
}

impl Response {
    pub fn new(status: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: vec![],
            body: body.into(),
            truncate: None,
        }
    }

    pub fn not_found() -> Self {
        Self::new("404 Not Found", vec![])
    }

    /// `bytes` as a static file server returns them: whole, as one requested range,
    /// or as `multipart/byteranges` for several.
    pub fn file(request: &Request, bytes: Vec<u8>) -> Self {
        match request.ranges() {
            None => Self::new("200 OK", bytes),
            Some(ranges) if ranges.len() == 1 => {
                let (a, b) = ranges[0];
                Self::new("206 Partial Content", &bytes[a..=b])
            }
            Some(ranges) => {
                let mut body = vec![];
                for (a, b) in ranges {
                    let header = format!(
                        "--test\r\nContent-Range: bytes {a}-{b}/{}\r\n\r\n",
                        bytes.len()
                    );
                    body.extend_from_slice(header.as_bytes());
                    body.extend_from_slice(&bytes[a..=b]);
                    body.extend_from_slice(b"\r\n");
                }
                body.extend_from_slice(b"--test--\r\n");
                let mut response = Self::new("206 Partial Content", body);
                response
                    .headers
                    .push("Content-Type: multipart/byteranges; boundary=test".into());
                response
            }
        }
    }
}

/// A connection the server reads a request from and writes the response to.
pub trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

/// An HTTP server on a local port, stopped when dropped. Every request is logged.
pub struct HttpServer {
    /// `http://127.0.0.1:PORT`.
    pub url: String,
    pub port: u16,
    pub requests: Arc<Mutex<Vec<Request>>>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl HttpServer {
    pub fn start(handler: impl FnMut(&Request) -> Response + Send + 'static) -> Self {
        Self::start_with(|stream| Box::new(stream), handler)
    }

    /// Like `start`, wrapping each accepted connection, e.g. in TLS. Connections whose
    /// request cannot be read are dropped.
    pub fn start_with(
        wrap: impl Fn(TcpStream) -> Box<dyn Stream> + Send + 'static,
        mut handler: impl FnMut(&Request) -> Response + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(vec![]));
        let stop = Arc::new(AtomicBool::new(false));
        let (log, stopping) = (requests.clone(), stop.clone());
        let worker = thread::spawn(move || {
            while !stopping.load(Ordering::Relaxed) {
                let stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(e) => panic!("{e}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(wrap(stream));
                let Some(request) = read_request(&mut reader) else {
                    continue;
                };
                log.lock().unwrap().push(request.clone());
                let response = handler(&request);
                let stream = reader.get_mut();
                let mut head = format!("HTTP/1.1 {}\r\n", response.status);
                for header in &response.headers {
                    head += &format!("{header}\r\n");
                }
                head += &format!(
                    "Content-Length: {}\r\nConnection: close\r\n\r\n",
                    response.body.len()
                );
                let sent = response.truncate.unwrap_or(response.body.len());
                // Clients may hang up early; that is their test's concern.
                let _ = stream.write_all(head.as_bytes());
                let _ = stream.write_all(&response.body[..sent]);
                let _ = stream.flush();
            }
        });
        Self {
            url: format!("http://127.0.0.1:{port}"),
            port,
            requests,
            stop,
            worker: Some(worker),
        }
    }
}

impl Drop for HttpServer {
    /// Stop the server; a failed assertion in the handler fails the test here.
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take()
            && let Err(panic) = worker.join()
            && !thread::panicking()
        {
            std::panic::resume_unwind(panic);
        }
    }
}

fn read_request(reader: &mut impl BufRead) -> Option<Request> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    let path = line.split_whitespace().nth(1)?.to_owned();
    let mut headers = vec![];
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
        }
    }
    Some(Request {
        line: line.trim_end().to_owned(),
        path,
        headers,
    })
}
