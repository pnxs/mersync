//! Text formatting shared by the commands.
use bytesize::ByteSize;
use mersync_sync::tree::ChunkDiff;
use mersync_transport::Metrics;
use std::time::{Duration, Instant};

pub fn bytes(n: u64) -> String {
    ByteSize(n).display().iec().to_string()
}

/// Time since `started`, to the millisecond.
pub fn elapsed(started: Instant) -> humantime::FormattedDuration {
    humantime::format_duration(Duration::from_millis(started.elapsed().as_millis() as u64))
}

pub fn plural(n: u64, word: &str) -> String {
    match (n, word.strip_suffix('y')) {
        (1, _) => format!("{n} {word}"),
        (_, Some(stem)) => format!("{n} {stem}ies"),
        (_, None) => format!("{n} {word}s"),
    }
}

/// A transfer rate of `n` bytes per second.
pub fn rate(n: f64) -> String {
    format!("{}/s", bytes(n.max(0.0) as u64))
}

/// One line describing network use; local file:// stores make no requests.
pub fn transfer(m: &Metrics) -> String {
    let total = m.metadata_bytes + m.chunk_bytes + m.prefetch_bytes;
    if m.requests == 0 {
        format!("{} read from the store", bytes(total))
    } else {
        format!(
            "{} downloaded in {}",
            bytes(total),
            plural(m.requests, "request")
        )
    }
}

/// `part` as a percentage of `total`, e.g. ` (12.5%)`, or nothing when `total` is 0.
fn percent(part: u64, total: u64) -> String {
    if total == 0 {
        String::new()
    } else {
        format!(" ({:.1}%)", 100.0 * part as f64 / total as f64)
    }
}

/// Chunk reuse of changed files: `different/total different, reused; total old -> new`.
pub fn chunk_counts(c: &ChunkDiff) -> String {
    format!(
        "{}/{} different, {} reused{}; total {} -> {}",
        c.different,
        c.total,
        c.reused,
        percent(c.reused, c.total),
        c.old_total,
        c.total
    )
}

/// Data reuse of changed files, optionally with the reused percentage.
pub fn chunk_data(c: &ChunkDiff, with_percent: bool) -> String {
    let reused = if with_percent {
        percent(c.reused_bytes, c.total_bytes)
    } else {
        String::new()
    };
    format!(
        "{} different, {} reused{reused}; total {} -> {}",
        bytes(c.different_bytes),
        bytes(c.reused_bytes),
        bytes(c.old_bytes),
        bytes(c.total_bytes)
    )
}
