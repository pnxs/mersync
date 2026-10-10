mod table;
use mersync_core::{Params, Result};
use std::io::Read;

const WINDOW: usize = 64;
const READ: usize = 65536;

/// Split a stream into content-defined chunks.
///
/// Boundaries match rolling every byte through the continuous recurrence
/// `h = rotl(h, 1) ^ T[in] ^ T[out]`. Because `rotl` by 64 is the identity, the
/// state after any byte depends only on the last 64 bytes (fewer at the start of
/// the stream). Bytes before a chunk's minimum length cannot cut, so they are
/// skipped and the state is primed from the 64 bytes ending at the minimum.
pub fn split(
    reader: &mut impl Read,
    params: Params,
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    params.validate()?;
    let (min, max) = (params.min as usize, params.max as usize);
    let mask = (1u64 << params.mask_bits) - 1;
    let t = &table::TABLE;
    let mut buf = vec![0u8; WINDOW + 4 * max + READ];
    // buf[0] is stream offset `base`; WINDOW bytes of history precede `start` once compacted.
    let mut base = 0u64;
    let (mut start, mut filled, mut eof) = (0usize, 0usize, false);
    loop {
        while !eof && filled < start + max {
            if filled + READ > buf.len() {
                let drop = start - WINDOW;
                buf.copy_within(drop..filled, 0);
                base += drop as u64;
                start -= drop;
                filled -= drop;
            }
            match reader.read(&mut buf[filled..filled + READ]) {
                Ok(0) => eof = true,
                Ok(n) => filled += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        let end = filled.min(start + max);
        if end == start {
            return Ok(());
        }
        let mut cut = end;
        let first = start + min;
        if first <= end {
            let mut hash = 0u64;
            for &b in &buf[first.saturating_sub(WINDOW)..first] {
                hash = hash.rotate_left(1) ^ t[b as usize];
            }
            if hash & mask == 0 {
                cut = first;
            } else if base > 0 || first >= WINDOW {
                for i in first..end {
                    hash = hash.rotate_left(1) ^ t[buf[i] as usize] ^ t[buf[i - WINDOW] as usize];
                    if hash & mask == 0 {
                        cut = i + 1;
                        break;
                    }
                }
            } else {
                for i in first..end {
                    hash = hash.rotate_left(1) ^ t[buf[i] as usize];
                    if i >= WINDOW {
                        hash ^= t[buf[i - WINDOW] as usize];
                    }
                    if hash & mask == 0 {
                        cut = i + 1;
                        break;
                    }
                }
            }
        }
        emit(&buf[start..cut])?;
        start = cut;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn chunks(b: &[u8]) -> Vec<Vec<u8>> {
        let mut c = vec![];
        split(
            &mut &b[..],
            Params {
                min: 64,
                max: 1024,
                mask_bits: 8,
                ..Params::default()
            },
            |b| {
                c.push(b.to_vec());
                Ok(())
            },
        )
        .unwrap();
        c
    }
    fn input(n: usize) -> Vec<u8> {
        let mut s = 19u64;
        (0..n)
            .map(|_| {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s as u8
            })
            .collect()
    }
    /// The byte-at-a-time recurrence the fast path must reproduce exactly.
    fn reference(data: &[u8], params: Params) -> Vec<usize> {
        let mut window = [0u8; 64];
        let (mut pos, mut filled, mut hash, mut len) = (0, 0, 0u64, 0usize);
        let mask = (1u64 << params.mask_bits) - 1;
        let mut out = vec![];
        for &b in data {
            hash = hash.rotate_left(1) ^ table::TABLE[b as usize];
            if filled == 64 {
                hash ^= table::TABLE[window[pos] as usize];
            } else {
                filled += 1;
            }
            window[pos] = b;
            pos = (pos + 1) % 64;
            len += 1;
            if len == params.max as usize || (len >= params.min as usize && hash & mask == 0) {
                out.push(len);
                len = 0;
            }
        }
        if len > 0 {
            out.push(len);
        }
        out
    }
    /// Returns at most `step` bytes per read to exercise refill and compaction.
    struct Trickle<'a>(&'a [u8], usize);
    impl Read for Trickle<'_> {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            let n = self.0.len().min(out.len()).min(self.1);
            out[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }
    #[test]
    fn matches_reference_recurrence() {
        let data = input(3_000_000);
        for (min, max, mask_bits) in [
            (1, 1, 1),
            (1, 7, 2),
            (3, 100, 4),
            (63, 64, 3),
            (64, 1024, 8),
            (65, 4096, 10),
            (500, 70000, 12),
            (16384, 262144, 16),
            (16384, 262144, 20),
        ] {
            let params = Params {
                min,
                max,
                mask_bits,
                ..Params::default()
            };
            for n in [0, 1, 63, 64, 65, 1000, 300_000, data.len()] {
                let expected = reference(&data[..n], params);
                for step in [1usize, 7, 4096, 65536, usize::MAX] {
                    if step == 1 && n > 100_000 {
                        continue;
                    }
                    let mut lengths = vec![];
                    let mut joined = vec![];
                    split(&mut Trickle(&data[..n], step), params, |c| {
                        lengths.push(c.len());
                        joined.extend_from_slice(c);
                        Ok(())
                    })
                    .unwrap();
                    assert_eq!(lengths, expected, "{params:?} n={n} step={step}");
                    assert_eq!(joined, &data[..n]);
                }
            }
        }
        let zeros = vec![0u8; 2_000_000];
        assert_eq!(
            {
                let mut lengths = vec![];
                split(&mut &zeros[..], Params::default(), |c| {
                    lengths.push(c.len());
                    Ok(())
                })
                .unwrap();
                lengths
            },
            reference(&zeros, Params::default())
        );
    }
    #[test]
    fn bounds_and_roundtrip() {
        for n in [0, 1, 63, 1024, 10000, 100000] {
            let data = input(n);
            let c = chunks(&data);
            assert_eq!(c.concat(), data);
            assert_eq!(c, chunks(&data));
            for c in c.iter().take(c.len().saturating_sub(1)) {
                assert!((64..=1024).contains(&c.len()));
            }
        }
    }
    #[test]
    fn inserted_and_deleted_byte_reuses_chunks() {
        let original = input(100000);
        let mut inserted = original.clone();
        inserted.insert(2000, 42);
        let mut deleted = original.clone();
        deleted.remove(2000);
        let old = chunks(&original);
        for new in [inserted, deleted] {
            let c = chunks(&new);
            assert!(c.iter().filter(|c| old.contains(c)).count() > old.len() * 9 / 10);
            assert_eq!(c.concat(), new);
        }
    }
    #[test]
    fn fixed_zero_vector() {
        let c = chunks(&[0; 3000]);
        assert_eq!(
            c.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![64; 46].into_iter().chain([56]).collect::<Vec<_>>()
        );
    }
}
