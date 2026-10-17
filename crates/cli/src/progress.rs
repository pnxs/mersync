use mersync_transport::{Progress, ProgressSnapshot};
use std::{
    io::{self, IsTerminal, Write},
    sync::{Mutex, MutexGuard, mpsc},
    thread,
    time::{Duration, Instant},
};

// The reporter and tracing share this lock so logs can temporarily clear the
// display, print above it, and redraw without mixing escape sequences or lines.
static DISPLAY: Mutex<Display> = Mutex::new(Display {
    lines: Vec::new(),
    drawn: 0,
});
struct Display {
    lines: Vec<String>,
    drawn: usize,
}
impl Display {
    fn clear(&mut self, out: &mut impl Write) -> io::Result<()> {
        if self.drawn > 0 {
            write!(out, "\x1b[{}A\r\x1b[J", self.drawn)?;
            self.drawn = 0;
        }
        Ok(())
    }
    fn draw(&mut self, out: &mut impl Write) -> io::Result<()> {
        let width = terminal_width().saturating_sub(1).max(1);
        for line in &self.lines {
            // Statistics use ASCII labels and units. Clipping each physical row
            // prevents wrapping from breaking cursor positioning on narrow terminals.
            let clipped: String = line.chars().take(width).collect();
            writeln!(out, "{clipped}")?;
            self.drawn += 1;
        }
        out.flush()
    }
}
fn terminal_width() -> usize {
    let mut size = std::mem::MaybeUninit::<libc::winsize>::zeroed();
    // SAFETY: ioctl writes a winsize to a valid, correctly sized pointer.
    if unsafe { libc::ioctl(libc::STDERR_FILENO, libc::TIOCGWINSZ, size.as_mut_ptr()) } == 0 {
        // SAFETY: the successful ioctl initialized the winsize.
        let columns = unsafe { size.assume_init() }.ws_col as usize;
        if columns > 0 {
            return columns;
        }
    }
    80
}
fn show(line: &str, finished: bool) {
    let mut display = DISPLAY.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = io::stderr().lock();
    if !out.is_terminal() {
        let _ = writeln!(out, "{line}");
        return;
    }
    let _ = display.clear(&mut out);
    // Keep the complete statistics visible as a compact display.
    let fields: Vec<_> = line.split(" | ").collect();
    display.lines = fields.chunks(2).map(|parts| parts.join(" | ")).collect();
    let _ = display.draw(&mut out);
    if finished {
        display.lines.clear();
        display.drawn = 0;
    }
}

pub(super) struct LogWriter {
    display: MutexGuard<'static, Display>,
    out: io::StderrLock<'static>,
}
pub(super) fn log_writer() -> LogWriter {
    let mut display = DISPLAY.lock().unwrap_or_else(|e| e.into_inner());
    let mut out = io::stderr().lock();
    let _ = display.clear(&mut out);
    LogWriter { display, out }
}
impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.out.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}
impl Drop for LogWriter {
    fn drop(&mut self) {
        let _ = self.display.draw(&mut self.out);
    }
}

/// A periodic stderr reporter, stopped and joined on success or error.
pub(super) struct Reporter {
    stop: mpsc::Sender<()>,
    worker: Option<thread::JoinHandle<()>>,
}
impl Reporter {
    pub fn start(progress: Progress, local: bool) -> Self {
        let (stop, receive) = mpsc::channel();
        let worker = thread::spawn(move || {
            let started = Instant::now();
            let mut previous = (started, 0);
            loop {
                let now = Instant::now();
                let s = progress.snapshot();
                let total = s.transferred_bytes();
                let seconds = now.duration_since(previous.0).as_secs_f64();
                let recent = total.saturating_sub(previous.1) as f64 / seconds.max(0.001);
                let elapsed = now.duration_since(started);
                let line = format_line(&s, elapsed, recent, local);
                // Broken stderr must not abort an otherwise valid sync.
                show(&line, false);
                previous = (now, total);
                if receive.recv_timeout(Duration::from_secs(2)).is_ok() {
                    let s = progress.snapshot();
                    let now = Instant::now();
                    let recent = s.transferred_bytes().saturating_sub(previous.1) as f64
                        / now.duration_since(previous.0).as_secs_f64().max(0.001);
                    show(
                        &format_line(&s, now.duration_since(started), recent, local),
                        true,
                    );
                    break;
                }
            }
        });
        Self {
            stop,
            worker: Some(worker),
        }
    }
}
impl Drop for Reporter {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
fn rate(n: f64) -> String {
    format!("{}/s", super::bytes(n.max(0.0) as u64))
}
fn format_line(s: &ProgressSnapshot, elapsed: Duration, recent: f64, local: bool) -> String {
    let changes = match (s.changed_files, s.changed_file_bytes) {
        (Some(files), Some(bytes)) => {
            format!("{files} changed files ({} full size)", super::bytes(bytes))
        }
        _ => "discovering changes".into(),
    };
    let total = s.transferred_bytes();
    format!(
        "sync [{:.0}s] {} | {} | {} {} ({} metadata) | {} recent, {} avg | {} written, {} reused | {} resumed | {} requests",
        elapsed.as_secs_f64(),
        s.phase,
        changes,
        super::bytes(total),
        if local { "read" } else { "received" },
        super::bytes(s.metadata_bytes),
        rate(recent),
        rate(total as f64 / elapsed.as_secs_f64().max(0.001)),
        super::bytes(s.written_bytes),
        super::bytes(s.reused_bytes),
        super::bytes(s.resumed_bytes),
        s.requests,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn distinguishes_changed_file_sizes_transfer_and_reuse() {
        let s = ProgressSnapshot {
            phase: "transferring",
            changed_files: Some(2),
            changed_file_bytes: Some(1024 * 1024),
            chunk_bytes: 1024,
            metadata_bytes: 1024,
            reused_bytes: 4096,
            written_bytes: 5120,
            requests: 3,
            ..Default::default()
        };
        let line = format_line(&s, Duration::from_secs(2), 512.0, false);
        assert!(line.contains("2 changed files"));
        assert!(line.contains("full size"));
        assert!(line.contains("received"));
        assert!(line.contains("512 B/s recent"));
        assert!(line.contains("3 requests"));
        assert!(!format_line(&s, Duration::ZERO, 0.0, true).contains("received"));
    }
}
