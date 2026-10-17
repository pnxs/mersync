//! Bounded multipart/byteranges decoding. Delimiters inside binary payloads are
//! harmless: each part is consumed using its validated Content-Range length.
use mersync_core::{Result, invalid};

pub(super) fn decode(content_type: &str, body: &[u8], wanted: &[(u64, u64)]) -> Result<Vec<u8>> {
    let bad = || invalid("invalid multipart byte ranges");
    let mut fields = content_type.split(';');
    if !fields
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("multipart/byteranges")
    {
        return Err(bad());
    }
    let mut boundary = None;
    for field in fields {
        if let Some((name, value)) = field.trim().split_once('=')
            && name.trim().eq_ignore_ascii_case("boundary")
        {
            if boundary.is_some() {
                return Err(bad());
            }
            boundary = Some(value.trim().trim_matches('"'));
        }
    }
    let boundary = boundary.ok_or_else(bad)?;
    if boundary.is_empty()
        || boundary.len() > 70
        || !boundary.bytes().all(|b| b.is_ascii_graphic() && b != b'"')
    {
        return Err(bad());
    }
    let delimiter = format!("--{boundary}");
    let mut rest = body;
    while rest.starts_with(b"\r\n") {
        rest = &rest[2..];
    }
    let mut parts = vec![];
    let mut total_size = None;
    loop {
        rest = rest.strip_prefix(delimiter.as_bytes()).ok_or_else(bad)?;
        if let Some(tail) = rest.strip_prefix(b"--") {
            if !(tail.is_empty() || tail == b"\r\n") {
                return Err(bad());
            }
            break;
        }
        rest = rest.strip_prefix(b"\r\n").ok_or_else(bad)?;
        let header_end = rest
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(bad)?;
        if header_end > 4096 || parts.len() >= 16 {
            return Err(bad());
        }
        let headers = std::str::from_utf8(&rest[..header_end]).map_err(|_| bad())?;
        let mut range = None;
        for line in headers.split("\r\n") {
            let (name, value) = line.split_once(':').ok_or_else(bad)?;
            if name.eq_ignore_ascii_case("content-range") {
                if range.is_some() {
                    return Err(bad());
                }
                let (span, total) = value
                    .trim()
                    .strip_prefix("bytes ")
                    .and_then(|v| v.split_once('/'))
                    .ok_or_else(bad)?;
                let (a, b) = span.split_once('-').ok_or_else(bad)?;
                let a: u64 = a.parse().map_err(|_| bad())?;
                let b: u64 = b.parse().map_err(|_| bad())?;
                if b < a {
                    return Err(bad());
                }
                let end = b.checked_add(1).ok_or_else(bad)?;
                if total != "*" {
                    let total: u64 = total.parse().map_err(|_| bad())?;
                    if end > total || total_size.is_some_and(|n| n != total) {
                        return Err(bad());
                    }
                    total_size = Some(total);
                }
                range = Some((a, end));
            }
        }
        let (start, end) = range.ok_or_else(bad)?;
        let length = usize::try_from(end - start).map_err(|_| bad())?;
        rest = &rest[header_end + 4..];
        if length > rest.len() || parts.iter().any(|&(a, b, _)| start < b && a < end) {
            return Err(bad());
        }
        // A server may coalesce requested ranges; reject unrelated parts.
        if !wanted
            .iter()
            .any(|&(a, n)| a >= start && a.checked_add(n).is_some_and(|b| b <= end))
        {
            return Err(bad());
        }
        parts.push((start, end, &rest[..length]));
        rest = rest[length..].strip_prefix(b"\r\n").ok_or_else(bad)?;
    }
    let mut out = vec![];
    for &(start, length) in wanted {
        let end = start.checked_add(length).ok_or_else(bad)?;
        let &(a, _, bytes) = parts
            .iter()
            .find(|&&(a, b, _)| a <= start && b >= end)
            .ok_or_else(bad)?;
        out.extend_from_slice(&bytes[(start - a) as usize..(end - a) as usize]);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reordered_quoted_ranges_and_binary_payload() {
        let body = b"--x\r\nContent-Range: bytes 10-12/20\r\n\r\nxyz\r\n--x\r\nContent-Range: bytes 0-4/20\r\n\r\n--x\0a\r\n--x--\r\n";
        assert_eq!(
            decode(
                "multipart/byteranges; boundary=\"x\"",
                body,
                &[(0, 5), (10, 3)]
            )
            .unwrap(),
            b"--x\0axyz"
        );
        assert!(decode("multipart/byteranges; boundary=x", body, &[(0, 6)]).is_err());
        assert!(
            decode(
                "multipart/byteranges; boundary=x",
                &body[..body.len() - 4],
                &[(0, 5)]
            )
            .is_err()
        );
    }
    #[test]
    fn coalesced_parts_are_sliced_and_bad_totals_rejected() {
        let body = b"--x\r\nContent-Range: bytes 0-5/6\r\n\r\nabcdef\r\n--x--\r\n";
        assert_eq!(
            decode("multipart/byteranges; boundary=x", body, &[(0, 2), (4, 2)]).unwrap(),
            b"abef"
        );
        let bad = b"--x\r\nContent-Range: bytes 0-5/3\r\n\r\nabcdef\r\n--x--\r\n";
        assert!(decode("multipart/byteranges; boundary=x", bad, &[(0, 2)]).is_err());
    }
}
