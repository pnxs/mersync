use serde::{Deserialize, Serialize};
use std::{fmt, io, str::FromStr};

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Io(#[from] io::Error),
}
pub fn invalid(msg: impl Into<String>) -> Error {
    Error::Invalid(msg.into())
}
/// Turn any displayable error into `Error::Invalid` carrying its message.
pub trait OrInvalid<T> {
    fn or_invalid(self) -> Result<T>;
}
impl<T, E: fmt::Display> OrInvalid<T> for std::result::Result<T, E> {
    fn or_invalid(self) -> Result<T> {
        self.map_err(|e| invalid(e.to_string()))
    }
}
pub const FANOUT: usize = 128;
/// Every metadata object encodes this schema version at map key 0.
pub const SCHEMA_VERSION: u64 = 1;
pub const MAX_METADATA: usize = 8 * 1024 * 1024;
pub const MAX_CHUNK: usize = 1024 * 1024;
pub const MAX_DEPTH: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Id(pub [u8; 32]);
impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}
impl FromStr for Id {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        if s.len() != 64
            || !s
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("invalid lowercase hash"));
        }
        let mut bytes = [0; 32];
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
                .map_err(|_| invalid("invalid hash"))?;
        }
        Ok(Self(bytes))
    }
}
impl TryFrom<String> for Id {
    type Error = Error;
    fn try_from(s: String) -> Result<Self> {
        s.parse()
    }
}
impl From<Id> for String {
    fn from(id: Id) -> String {
        id.to_string()
    }
}
pub fn hash(tag: &str, bytes: &[u8]) -> Id {
    let mut h = blake3::Hasher::new();
    h.update(b"mersync\0");
    h.update(tag.as_bytes());
    h.update(b"\0v1\0");
    h.update(bytes);
    Id(*h.finalize().as_bytes())
}
pub fn data_id(bytes: &[u8]) -> Id {
    hash("data", bytes)
}
pub fn file_hasher() -> blake3::Hasher {
    blake3::Hasher::new()
}
/// Incremental hasher naming a v2 pack file by its complete contents.
pub fn pack_hasher() -> blake3::Hasher {
    let mut h = blake3::Hasher::new();
    h.update(b"mersync\0pack\0v2\0");
    h
}
/// Average number of entries per page (directory pages and chunk lists): a page ends
/// after an item whose key hashes to a multiple of this, or at `FANOUT` items.
pub const PAGE_TARGET: u32 = 64;
/// Whether a page ends after the item with `key` at `level` (0 = leaf pages). Keys
/// are entry names, chunk IDs or child node IDs, so inserting or removing an item
/// only regroups its neighbourhood instead of shifting every later page.
pub fn page_boundary(key: &[u8], level: usize) -> bool {
    let mut h = blake3::Hasher::new();
    h.update(b"mersync\0page\0v1\0");
    h.update(&(level as u64).to_be_bytes());
    h.update(key);
    let b = h.finalize();
    u32::from_be_bytes(b.as_bytes()[..4].try_into().unwrap()) % PAGE_TARGET == 0
}
/// A relative path of valid names, as used by entries of flattened directories.
pub fn path_valid(path: &str) -> Result<()> {
    if path.split('/').count() > MAX_DEPTH + 1 {
        return Err(invalid("path too deep"));
    }
    path.split('/').try_for_each(name_valid)
}
pub fn name_valid(name: &str) -> Result<()> {
    if name.is_empty() || matches!(name, "." | "..") || name.contains(['/', '\\', '\0']) {
        return Err(invalid("unsafe path component"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Params {
    pub version: u64,
    pub min: u64,
    pub max: u64,
    pub mask_bits: u64,
}
impl Default for Params {
    fn default() -> Self {
        Self {
            version: 1,
            min: 16384,
            max: 262144,
            mask_bits: 16,
        }
    }
}
impl Params {
    pub fn validate(self) -> Result<()> {
        if self.version != 1
            || self.min == 0
            || self.min > self.max
            || self.max > MAX_CHUNK as u64
            || !(1..=20).contains(&self.mask_bits)
        {
            return Err(invalid("unsupported/invalid chunker parameters"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    pub executable: u32,
    pub mtime: Option<(i64, u32)>,
}
impl Metadata {
    fn validate(&self) -> Result<()> {
        if self.executable & !0o111 != 0 || self.mtime.is_some_and(|(_, n)| n >= 1_000_000_000) {
            return Err(invalid("invalid selected metadata"));
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Directory,
    File,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub name: String,
    pub kind: Kind,
    pub id: Id,
    /// Canonical root-relative path of this source hardlink group's first member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardlink: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chunk {
    pub id: Id,
    pub length: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Branch {
    pub id: Id,
    pub bytes: u64,
    pub chunks: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Object {
    Directory {
        metadata: Metadata,
        entries: Vec<Entry>,
        pages: Vec<Id>,
    },
    File {
        size: u64,
        digest: Id,
        tree: Option<Id>,
        params: Params,
        metadata: Metadata,
    },
    ChunkListNode {
        leaves: Vec<Chunk>,
        branches: Vec<Branch>,
    },
    Snapshot {
        root: Id,
        params: Params,
        /// Whether any directory entry declares a hardlink group; lets readers skip
        /// group validation for trees without links.
        hardlinks: bool,
    },
}
impl Object {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Directory { .. } => "directory",
            Self::File { .. } => "file",
            Self::ChunkListNode { .. } => "chunk_list",
            Self::Snapshot { .. } => "snapshot",
        }
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut bytes = Vec::new();
        encode_value(&self.value(), &mut bytes);
        if bytes.len() > MAX_METADATA {
            return Err(invalid("metadata size limit"));
        }
        Ok(bytes)
    }
    pub fn id(&self) -> Result<Id> {
        Ok(hash(self.tag(), &self.encode()?))
    }
    pub fn decode(bytes: &[u8], expected: Id) -> Result<Self> {
        if bytes.len() > MAX_METADATA {
            return Err(invalid("metadata size limit"));
        }
        let v = decode_value(bytes)?;
        let obj = Self::from_value(v)?;
        obj.validate()?;
        if hash(obj.tag(), bytes) != expected {
            return Err(invalid("metadata hash mismatch"));
        }
        Ok(obj)
    }
    fn validate(&self) -> Result<()> {
        match self {
            Self::Directory {
                metadata,
                entries,
                pages,
            } => {
                metadata.validate()?;
                if entries.len() > FANOUT
                    || pages.len() > FANOUT
                    || (!entries.is_empty() && !pages.is_empty())
                {
                    return Err(invalid("directory fanout/shape"));
                }
                let mut last: Option<&str> = None;
                for e in entries {
                    path_valid(&e.name)?;
                    if let Some(anchor) = &e.hardlink {
                        if e.kind != Kind::File || anchor.split('/').count() > MAX_DEPTH + 1 {
                            return Err(invalid("invalid hardlink entry"));
                        }
                        for component in anchor.split('/') {
                            name_valid(component)?;
                        }
                    }
                    if last.is_some_and(|l| l >= e.name.as_str()) {
                        return Err(invalid("unsorted/duplicate directory entries"));
                    }
                    last = Some(&e.name);
                }
            }
            Self::File {
                size,
                tree,
                params,
                metadata,
                ..
            } => {
                params.validate()?;
                metadata.validate()?;
                if (*size == 0) != tree.is_none() {
                    return Err(invalid("invalid empty file tree"));
                }
            }
            Self::ChunkListNode { leaves, branches } => {
                if leaves.len() > FANOUT
                    || branches.len() > FANOUT
                    || leaves.is_empty() == branches.is_empty()
                {
                    return Err(invalid("chunk tree fanout/shape"));
                }
                if leaves
                    .iter()
                    .any(|c| c.length == 0 || c.length > MAX_CHUNK as u64)
                    || branches.iter().any(|b| b.bytes == 0 || b.chunks == 0)
                {
                    return Err(invalid("invalid chunk length/count"));
                }
            }
            Self::Snapshot { params, .. } => params.validate()?,
        }
        Ok(())
    }
    /// IDs of the metadata objects this object refers to. Data chunks of a chunk
    /// list's leaves are not included.
    pub fn children(&self) -> Vec<Id> {
        match self {
            Self::Snapshot { root, .. } => vec![*root],
            Self::Directory { entries, pages, .. } => entries
                .iter()
                .map(|e| e.id)
                .chain(pages.iter().copied())
                .collect(),
            Self::File { tree, .. } => tree.iter().copied().collect(),
            Self::ChunkListNode { branches, .. } => branches.iter().map(|b| b.id).collect(),
        }
    }
    fn value(&self) -> Value {
        let (typ, fields) = match self {
            Self::Directory {
                metadata,
                entries,
                pages,
            } => (
                1,
                vec![
                    meta_value(metadata),
                    Value::Array(
                        entries
                            .iter()
                            .map(|e| {
                                Value::Array(vec![
                                    Value::Text(e.name.clone()),
                                    Value::UInt(match e.kind {
                                        Kind::Directory => 1,
                                        Kind::File => 2,
                                    }),
                                    id_value(e.id),
                                    e.hardlink.clone().map(Value::Text).unwrap_or(Value::Null),
                                ])
                            })
                            .collect(),
                    ),
                    Value::Array(pages.iter().map(|id| id_value(*id)).collect()),
                ],
            ),
            Self::File {
                size,
                digest,
                tree,
                params,
                metadata,
            } => (
                2,
                vec![
                    Value::UInt(*size),
                    id_value(*digest),
                    tree.map(id_value).unwrap_or(Value::Null),
                    params_value(*params),
                    meta_value(metadata),
                ],
            ),
            Self::ChunkListNode { leaves, branches } => (
                3,
                vec![
                    Value::Array(
                        leaves
                            .iter()
                            .map(|c| Value::Array(vec![id_value(c.id), Value::UInt(c.length)]))
                            .collect(),
                    ),
                    Value::Array(
                        branches
                            .iter()
                            .map(|b| {
                                Value::Array(vec![
                                    id_value(b.id),
                                    Value::UInt(b.bytes),
                                    Value::UInt(b.chunks),
                                ])
                            })
                            .collect(),
                    ),
                ],
            ),
            Self::Snapshot {
                root,
                params,
                hardlinks,
            } => (
                4,
                vec![
                    id_value(*root),
                    params_value(*params),
                    Value::UInt(u64::from(*hardlinks)),
                ],
            ),
        };
        Value::Map(
            [(0, Value::UInt(SCHEMA_VERSION)), (1, Value::UInt(typ))]
                .into_iter()
                .chain(
                    fields
                        .into_iter()
                        .enumerate()
                        .map(|(i, v)| (i as u64 + 2, v)),
                )
                .collect(),
        )
    }
    fn from_value(v: Value) -> Result<Self> {
        let Value::Map(fields) = v else {
            return Err(invalid("expected metadata map"));
        };
        if fields.iter().enumerate().any(|(i, (k, _))| *k != i as u64) {
            return Err(invalid("unknown/missing map key"));
        }
        let mut v = fields.into_iter().map(|(_, v)| v);
        if uint(v.next().ok_or_else(|| invalid("missing version"))?)? != SCHEMA_VERSION {
            return Err(invalid("unknown schema version"));
        }
        let typ = uint(v.next().ok_or_else(|| invalid("missing type"))?)?;
        let mut next = || v.next().ok_or_else(|| invalid("missing field"));
        let obj = match typ {
            1 => Self::Directory {
                metadata: parse_meta(next()?)?,
                entries: array(next()?)?
                    .into_iter()
                    .map(|v| {
                        let [n, k, id, link] = fixed::<4>(v)?;
                        let hardlink = match link {
                            Value::Null => None,
                            Value::Text(s) => Some(s),
                            _ => return Err(invalid("invalid hardlink anchor")),
                        };
                        let Value::Text(name) = n else {
                            return Err(invalid("expected name"));
                        };
                        let kind = match uint(k)? {
                            1 => Kind::Directory,
                            2 => Kind::File,
                            _ => return Err(invalid("invalid entry kind")),
                        };
                        Ok(Entry {
                            name,
                            kind,
                            id: parse_id(id)?,
                            hardlink,
                        })
                    })
                    .collect::<Result<_>>()?,
                pages: array(next()?)?
                    .into_iter()
                    .map(parse_id)
                    .collect::<Result<_>>()?,
            },
            2 => Self::File {
                size: uint(next()?)?,
                digest: parse_id(next()?)?,
                tree: match next()? {
                    Value::Null => None,
                    v => Some(parse_id(v)?),
                },
                params: parse_params(next()?)?,
                metadata: parse_meta(next()?)?,
            },
            3 => Self::ChunkListNode {
                leaves: array(next()?)?
                    .into_iter()
                    .map(|v| {
                        let [id, n] = fixed::<2>(v)?;
                        Ok(Chunk {
                            id: parse_id(id)?,
                            length: uint(n)?,
                        })
                    })
                    .collect::<Result<_>>()?,
                branches: array(next()?)?
                    .into_iter()
                    .map(|v| {
                        let [id, b, c] = fixed::<3>(v)?;
                        Ok(Branch {
                            id: parse_id(id)?,
                            bytes: uint(b)?,
                            chunks: uint(c)?,
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            4 => Self::Snapshot {
                root: parse_id(next()?)?,
                params: parse_params(next()?)?,
                hardlinks: match uint(next()?)? {
                    0 => false,
                    1 => true,
                    _ => return Err(invalid("invalid hardlink flag")),
                },
            },
            _ => return Err(invalid("unknown object type")),
        };
        if v.next().is_some() {
            return Err(invalid("unknown metadata field"));
        }
        Ok(obj)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    UInt(u64),
    Negative(u64),
    Bytes(Vec<u8>),
    Text(String),
    Array(Vec<Value>),
    Map(Vec<(u64, Value)>),
    Null,
}
fn id_value(id: Id) -> Value {
    Value::Bytes(id.0.to_vec())
}
fn parse_id(v: Value) -> Result<Id> {
    let Value::Bytes(b) = v else {
        return Err(invalid("expected hash bytes"));
    };
    Ok(Id(b.try_into().map_err(|_| invalid("hash length"))?))
}
fn uint(v: Value) -> Result<u64> {
    if let Value::UInt(n) = v {
        Ok(n)
    } else {
        Err(invalid("expected unsigned integer"))
    }
}
fn array(v: Value) -> Result<Vec<Value>> {
    if let Value::Array(a) = v {
        Ok(a)
    } else {
        Err(invalid("expected array"))
    }
}
fn fixed<const N: usize>(v: Value) -> Result<[Value; N]> {
    array(v)?.try_into().map_err(|_| invalid("array arity"))
}
fn params_value(p: Params) -> Value {
    Value::Array(vec![
        Value::UInt(p.version),
        Value::UInt(p.min),
        Value::UInt(p.max),
        Value::UInt(p.mask_bits),
    ])
}
fn parse_params(v: Value) -> Result<Params> {
    let [a, b, c, d] = fixed::<4>(v)?;
    Ok(Params {
        version: uint(a)?,
        min: uint(b)?,
        max: uint(c)?,
        mask_bits: uint(d)?,
    })
}
fn meta_value(m: &Metadata) -> Value {
    Value::Array(vec![
        Value::UInt(m.executable as u64),
        m.mtime
            .map(|(s, _)| {
                if s >= 0 {
                    Value::UInt(s as u64)
                } else {
                    Value::Negative((-1_i128 - s as i128) as u64)
                }
            })
            .unwrap_or(Value::Null),
        m.mtime
            .map(|(_, n)| Value::UInt(n as u64))
            .unwrap_or(Value::Null),
    ])
}
fn parse_meta(v: Value) -> Result<Metadata> {
    let [e, s, n] = fixed::<3>(v)?;
    let mtime = match (s, n) {
        (Value::Null, Value::Null) => None,
        (s, n) => {
            let s = match s {
                Value::UInt(n) => i64::try_from(n).map_err(|_| invalid("mtime overflow"))?,
                Value::Negative(n) => {
                    i64::try_from(-1_i128 - n as i128).map_err(|_| invalid("mtime overflow"))?
                }
                _ => return Err(invalid("mtime type")),
            };
            Some((
                s,
                u32::try_from(uint(n)?).map_err(|_| invalid("mtime overflow"))?,
            ))
        }
    };
    Ok(Metadata {
        executable: u32::try_from(uint(e)?).map_err(|_| invalid("mode overflow"))?,
        mtime,
    })
}
fn head(major: u8, n: u64, out: &mut Vec<u8>) {
    let tag = major << 5;
    if n < 24 {
        out.push(tag | n as u8)
    } else if n <= u8::MAX as u64 {
        out.extend([tag | 24, n as u8])
    } else if n <= u16::MAX as u64 {
        out.push(tag | 25);
        out.extend((n as u16).to_be_bytes())
    } else if n <= u32::MAX as u64 {
        out.push(tag | 26);
        out.extend((n as u32).to_be_bytes())
    } else {
        out.push(tag | 27);
        out.extend(n.to_be_bytes())
    }
}
pub fn encode_value(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::UInt(n) => head(0, *n, out),
        Value::Negative(n) => head(1, *n, out),
        Value::Bytes(b) => {
            head(2, b.len() as u64, out);
            out.extend(b)
        }
        Value::Text(s) => {
            head(3, s.len() as u64, out);
            out.extend(s.as_bytes())
        }
        Value::Array(a) => {
            head(4, a.len() as u64, out);
            for v in a {
                encode_value(v, out)
            }
        }
        Value::Map(m) => {
            head(5, m.len() as u64, out);
            for (k, v) in m {
                head(0, *k, out);
                encode_value(v, out)
            }
        }
        Value::Null => out.push(0xf6),
    }
}
pub fn decode_value(bytes: &[u8]) -> Result<Value> {
    struct Parser<'a> {
        b: &'a [u8],
        i: usize,
    }
    impl Parser<'_> {
        fn take(&mut self, n: usize) -> Result<&[u8]> {
            let end = self
                .i
                .checked_add(n)
                .ok_or_else(|| invalid("length overflow"))?;
            let b = self
                .b
                .get(self.i..end)
                .ok_or_else(|| invalid("truncated CBOR"))?;
            self.i = end;
            Ok(b)
        }
        fn value(&mut self, depth: usize) -> Result<Value> {
            if depth > 64 {
                return Err(invalid("CBOR depth limit"));
            }
            let h = self.take(1)?[0];
            if h == 0xf6 {
                return Ok(Value::Null);
            }
            let major = h >> 5;
            let ai = h & 31;
            let n = match ai {
                0..=23 => ai as u64,
                24 => {
                    let n = self.take(1)?[0] as u64;
                    if n < 24 {
                        return Err(invalid("noncanonical integer"));
                    }
                    n
                }
                25 => {
                    let n = u16::from_be_bytes(self.take(2)?.try_into().unwrap()) as u64;
                    if n <= 255 {
                        return Err(invalid("noncanonical integer"));
                    }
                    n
                }
                26 => {
                    let n = u32::from_be_bytes(self.take(4)?.try_into().unwrap()) as u64;
                    if n <= 65535 {
                        return Err(invalid("noncanonical integer"));
                    }
                    n
                }
                27 => {
                    let n = u64::from_be_bytes(self.take(8)?.try_into().unwrap());
                    if n <= u32::MAX as u64 {
                        return Err(invalid("noncanonical integer"));
                    }
                    n
                }
                _ => return Err(invalid("unsupported CBOR encoding")),
            };
            match major {
                0 => Ok(Value::UInt(n)),
                1 => Ok(Value::Negative(n)),
                2 | 3 => {
                    let len = usize::try_from(n).map_err(|_| invalid("length overflow"))?;
                    let b = self.take(len)?;
                    if major == 2 {
                        Ok(Value::Bytes(b.to_vec()))
                    } else {
                        Ok(Value::Text(
                            std::str::from_utf8(b)
                                .map_err(|_| invalid("invalid UTF-8"))?
                                .to_owned(),
                        ))
                    }
                }
                4 | 5 => {
                    if n > 4096 || n as usize > self.b.len() - self.i {
                        return Err(invalid("collection size limit"));
                    }
                    if major == 4 {
                        let mut a = Vec::new();
                        for _ in 0..n {
                            a.push(self.value(depth + 1)?);
                        }
                        Ok(Value::Array(a))
                    } else {
                        let mut m = Vec::new();
                        for _ in 0..n {
                            let k = uint(self.value(depth + 1)?)?;
                            if m.last().is_some_and(|(prev, _)| *prev >= k) {
                                return Err(invalid("map key order/duplicate"));
                            }
                            m.push((k, self.value(depth + 1)?));
                        }
                        Ok(Value::Map(m))
                    }
                }
                _ => Err(invalid("unsupported CBOR type")),
            }
        }
    }
    if bytes.len() > MAX_METADATA {
        return Err(invalid("CBOR size limit"));
    }
    let mut p = Parser { b: bytes, i: 0 };
    let v = p.value(0)?;
    if p.i != bytes.len() {
        return Err(invalid("trailing CBOR bytes"));
    }
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_vectors() {
        for (v, b) in [
            (Value::UInt(23), vec![0x17]),
            (Value::UInt(24), vec![0x18, 0x18]),
            (Value::UInt(256), vec![0x19, 1, 0]),
            (Value::Bytes(vec![]), vec![0x40]),
            (
                Value::Map(vec![(0, Value::UInt(1)), (1, Value::UInt(2))]),
                vec![0xa2, 0, 1, 1, 2],
            ),
        ] {
            let mut out = vec![];
            encode_value(&v, &mut out);
            assert_eq!(out, b);
            assert_eq!(decode_value(&out).unwrap(), v);
        }
        for b in [
            &[0x18, 0x17][..],
            &[0x9f, 1, 0xff],
            &[0xa2, 1, 2, 0, 1],
            &[0xa2, 0, 1, 0, 2],
            &[0xf9, 0, 0],
            &[0x40, 0],
        ] {
            assert!(decode_value(b).is_err());
        }
    }
    #[test]
    fn object_integrity_and_schema() {
        let o = Object::Snapshot {
            root: Id([7; 32]),
            params: Params::default(),
            hardlinks: false,
        };
        let b = o.encode().unwrap();
        assert_eq!(Object::decode(&b, o.id().unwrap()).unwrap(), o);
        assert!(Object::decode(&b, Id([0; 32])).is_err());
        assert_eq!(b[2], SCHEMA_VERSION as u8);
        let mut bad = b.clone();
        bad[2] = 2;
        assert!(Object::decode(&bad, hash("snapshot", &bad)).is_err());
    }
    #[test]
    fn hardlink_anchors_roundtrip_and_reject_unsafe_paths() {
        let entry = Entry {
            name: "alias".into(),
            kind: Kind::File,
            id: Id([8; 32]),
            hardlink: Some("dir/first".into()),
        };
        let directory = Object::Directory {
            metadata: Metadata::default(),
            entries: vec![entry.clone()],
            pages: vec![],
        };
        let bytes = directory.encode().unwrap();
        assert_eq!(
            Object::decode(&bytes, directory.id().unwrap()).unwrap(),
            directory
        );
        // A file in the deepest allowed directory has MAX_DEPTH + 1 components.
        let deepest = vec!["d"; MAX_DEPTH + 1].join("/");
        let linked = |anchor: String| Object::Directory {
            metadata: Metadata::default(),
            entries: vec![Entry {
                hardlink: Some(anchor),
                ..entry.clone()
            }],
            pages: vec![],
        };
        assert!(linked(deepest.clone()).encode().is_ok());
        assert!(linked(format!("{deepest}/d")).encode().is_err());
        for anchor in [
            "",
            "/absolute",
            "../escape",
            "a/../escape",
            "a//b",
            "a\\b",
            "a\0b",
        ] {
            let directory = Object::Directory {
                metadata: Metadata::default(),
                entries: vec![Entry {
                    hardlink: Some(anchor.into()),
                    ..entry.clone()
                }],
                pages: vec![],
            };
            assert!(directory.encode().is_err());
        }
        let directory = Object::Directory {
            metadata: Metadata::default(),
            entries: vec![Entry {
                kind: Kind::Directory,
                ..entry
            }],
            pages: vec![],
        };
        assert!(directory.encode().is_err());
    }
    #[test]
    fn paths() {
        for s in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
            assert!(name_valid(s).is_err());
        }
        assert!(name_valid("café").is_ok());
    }
}

#[cfg(test)]
mod hostile_tests {
    use super::*;
    #[test]
    fn hostile_bytes_never_panic() {
        let mut state = 7u64;
        for n in 0..20000 {
            let mut bytes = vec![0; n % 257];
            for b in &mut bytes {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *b = state as u8;
            }
            let _ = decode_value(&bytes);
            let _ = Object::decode(&bytes, Id([0; 32]));
        }
    }
    #[test]
    fn wrong_keys_huge_collections_and_depth() {
        for bytes in [
            &[0xa2, 2, 1, 3, 4][..],
            &[0x9a, 0xff, 0xff, 0xff, 0xff],
            &[0x5b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        ] {
            assert!(Object::decode(bytes, hash("snapshot", bytes)).is_err());
        }
        let mut bytes = vec![0x81; 66];
        bytes.push(0);
        assert!(decode_value(&bytes).is_err());
        assert!(
            Params {
                min: 0,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}
