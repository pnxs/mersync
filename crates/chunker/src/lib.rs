mod table;
use mersync_core::{Params, Result};
use std::io::Read;

pub fn split(
    reader: &mut impl Read,
    params: Params,
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    params.validate()?;
    let mut window = [0u8; 64];
    let mut pos = 0;
    let mut filled = 0;
    let mut hash = 0u64;
    let mask = (1u64 << params.mask_bits) - 1;
    let mut chunk = Vec::with_capacity(params.max as usize);
    let mut buf = [0u8; 65536];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        for &b in &buf[..n] {
            hash = hash.rotate_left(1) ^ table::TABLE[b as usize];
            if filled == 64 {
                hash ^= table::TABLE[window[pos] as usize];
            } else {
                filled += 1;
            }
            window[pos] = b;
            pos = (pos + 1) % 64;
            chunk.push(b);
            if chunk.len() == params.max as usize
                || (chunk.len() >= params.min as usize && hash & mask == 0)
            {
                emit(&chunk)?;
                chunk.clear();
            }
        }
    }
    if !chunk.is_empty() {
        emit(&chunk)?;
    }
    Ok(())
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
