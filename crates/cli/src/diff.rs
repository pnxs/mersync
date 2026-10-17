//! `mersync diff`: changes between two snapshots, optionally with chunk reuse.
use crate::{
    Output,
    fmt::{bytes, chunk_counts, chunk_data, plural},
};
use mersync_core::{Id, Kind, OrInvalid, Result, invalid};
use mersync_sync::{
    PendingSync,
    tree::{self, ChunkDiff, Operation},
};
use mersync_transport::{Source, forward_source};
use serde_json::json;
use std::io::{self, Write};

/// Preview reads exact metadata ranges, without speculative reads of nearby
/// payload or changes to installed/pending roots.
pub struct MetadataOnly<'a>(pub &'a mut dyn Source);
impl Source for MetadataOnly<'_> {
    forward_source!(0: object, latest);
    fn data(&mut self, _id: Id, _length: u64) -> Result<Vec<u8>> {
        Err(invalid("diff must not read file contents"))
    }
}

pub fn print_diff(
    out: &Output,
    store: &mut dyn Source,
    from: Id,
    to: Id,
    verbose: bool,
    pending: Option<&PendingSync>,
) -> Result<()> {
    tree::validate_hardlink_groups(store, to)?;
    let mut w = io::stdout().lock();
    if out.json {
        let version = tree::REPORT_VERSION;
        write!(
            w,
            "{{\"version\":{version},\"from\":\"{from}\",\"to\":\"{to}\","
        )?;
        if let Some(pending) = pending {
            write!(w, "\"pending_sync\":")?;
            serde_json::to_writer(&mut w, pending).or_invalid()?;
            write!(w, ",")?;
        }
        write!(w, "\"changes\":[")?;
    } else if let Some(pending) = pending.filter(|_| !out.quiet) {
        writeln!(w, "Snapshot baseline: {from}\nComparison target: {to}")?;
        writeln!(w, "Pending sync: {} ({})", pending.target, pending.phase)?;
        writeln!(
            w,
            "Comparing snapshots; current files may reflect an incomplete sync."
        )?;
    }
    let mut count = 0u64;
    let mut summary = ChunkDiff::default();
    tree::diff_with_source(store, from, to, |source, c| {
        let chunks = if verbose && c.kind == Kind::File {
            let chunks = tree::chunk_diff(source, c.old, c.new)?;
            summary.add(&chunks)?;
            Some(chunks)
        } else {
            None
        };
        // Quiet still walks both trees so problems surface as errors.
        if out.json {
            if count > 0 {
                write!(w, ",")?;
            }
            if let Some(chunks) = &chunks {
                let mut value = serde_json::to_value(&c).or_invalid()?;
                value["chunks"] = json!(chunks);
                serde_json::to_writer(&mut w, &value).or_invalid()?;
            } else {
                serde_json::to_writer(&mut w, &c).or_invalid()?;
            }
        } else if !out.quiet {
            let mark = match c.operation {
                Operation::Add => '+',
                Operation::Update => '~',
                Operation::Delete => '-',
            };
            let slash = if c.kind == Kind::Directory { "/" } else { "" };
            let path = if c.path.is_empty() { "." } else { &c.path };
            write!(w, "{mark} {path}{slash}")?;
            if let Some(chunks) = chunks {
                if c.operation == Operation::Delete {
                    let n = chunks.old_total;
                    write!(w, "  [chunks: {n} removed; total {n} -> 0]")?;
                } else {
                    write!(w, "  [chunks: {}]", chunk_counts(&chunks))?;
                }
                write!(w, "  [data: {}]", chunk_data(&chunks, false))?;
            }
            writeln!(w)?;
        }
        count += 1;
        Ok(())
    })?;
    if out.json {
        write!(w, "]")?;
        if verbose {
            write!(w, ",\"chunk_summary\":")?;
            serde_json::to_writer(&mut w, &summary).or_invalid()?;
        }
        writeln!(w, "}}")?;
    } else if !out.quiet {
        writeln!(w, "{}", plural(count, "change"))?;
        if verbose {
            writeln!(w, "Chunks (changed files): {}", chunk_counts(&summary))?;
            writeln!(w, "Data (changed files): {}", chunk_data(&summary, true))?;
            writeln!(
                w,
                "Estimated content download: {} (excludes metadata and protocol overhead)",
                bytes(summary.different_bytes)
            )?;
        }
    }
    Ok(())
}
