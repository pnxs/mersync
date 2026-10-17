//! Lightweight shared counters for observers; workers never print to the terminal.
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct ProgressSnapshot {
    pub phase: &'static str,
    /// Known after comparing snapshots; absent while discovering changes.
    pub changed_files: Option<u64>,
    /// Full sizes of changed target files, not a network delta estimate.
    pub changed_file_bytes: Option<u64>,
    pub written_bytes: u64,
    pub reused_bytes: u64,
    pub resumed_bytes: u64,
    pub metadata_bytes: u64,
    pub chunk_bytes: u64,
    pub prefetch_bytes: u64,
    pub requests: u64,
}
impl ProgressSnapshot {
    pub fn transferred_bytes(&self) -> u64 {
        self.metadata_bytes + self.chunk_bytes + self.prefetch_bytes
    }
}

#[derive(Clone, Copy)]
pub enum ProgressEvent {
    Phase(&'static str),
    Changes { files: u64, bytes: u64 },
    Written(u64),
    Reused(u64),
    Resumed(u64),
}

/// Shared live counters of one sync, updated by the transport and the sync engine.
#[derive(Clone, Debug, Default)]
pub struct Progress(Arc<Mutex<ProgressSnapshot>>);
impl Progress {
    pub fn snapshot(&self) -> ProgressSnapshot {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn record(&self, event: ProgressEvent) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        match event {
            ProgressEvent::Phase(phase) => s.phase = phase,
            ProgressEvent::Changes { files, bytes } => {
                s.changed_files = Some(files);
                s.changed_file_bytes = Some(bytes);
            }
            ProgressEvent::Written(n) => s.written_bytes += n,
            ProgressEvent::Reused(n) => s.reused_bytes += n,
            ProgressEvent::Resumed(n) => s.resumed_bytes += n,
        }
    }
    pub(super) fn request(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).requests += 1;
    }
    pub(super) fn transfer(&self, n: usize, class: super::Class) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        match class {
            super::Class::Metadata => s.metadata_bytes += n as u64,
            super::Class::Chunk => s.chunk_bytes += n as u64,
            super::Class::Prefetch => s.prefetch_bytes += n as u64,
        }
    }
}
