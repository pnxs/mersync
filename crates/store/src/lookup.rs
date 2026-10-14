//! Persistent radix lookup: bounded immutable pages routed by object hash nibbles.
use crate::{INDEX_LIST, Id, Location, Result, Store, atomic_write, bounded_read, invalid};
use std::collections::{BTreeMap, BTreeSet};

pub const LOOKUP_REF: &str = "v1/refs/lookup";
const LEAF_ENTRIES: usize = 256;
const RECORD: usize = 76;
pub const MAX_LOOKUP_BYTES: usize = 1 + LEAF_ENTRIES * RECORD;

pub fn lookup_url(id: Id) -> String {
    format!("v1/lookup/{:02x}/{id}.lix", id.0[0])
}
pub fn lookup_id(bytes: &[u8]) -> Id {
    mersync_core::hash("pack-lookup", bytes)
}
pub fn parse_lookup_ref(bytes: &[u8]) -> Result<(Id, Id)> {
    if bytes.len() != 130 {
        return Err(invalid("invalid lookup ref"));
    }
    Ok((
        crate::parse_ref(&bytes[..65])?,
        crate::parse_ref(&bytes[65..])?,
    ))
}

#[derive(Debug)]
pub enum LookupNode {
    Leaf(Vec<(Id, Location)>),
    Branch([Option<Id>; 16]),
}
impl LookupNode {
    pub fn slot(id: Id, depth: usize) -> usize {
        if depth % 2 == 0 {
            (id.0[depth / 2] >> 4) as usize
        } else {
            (id.0[depth / 2] & 15) as usize
        }
    }
    pub fn decode(bytes: &[u8], id: Id) -> Result<Self> {
        let bad = || invalid("invalid lookup page");
        if bytes.is_empty() || bytes.len() > MAX_LOOKUP_BYTES || lookup_id(bytes) != id {
            return Err(bad());
        }
        match bytes[0] {
            b'L' if (bytes.len() - 1).is_multiple_of(RECORD) => {
                let mut entries = vec![];
                for r in bytes[1..].chunks_exact(RECORD) {
                    let id = Id(r[..32].try_into().unwrap());
                    let loc = Location {
                        pack: Id(r[32..64].try_into().unwrap()),
                        offset: u64::from_be_bytes(r[64..72].try_into().unwrap()),
                        length: u32::from_be_bytes(r[72..].try_into().unwrap()),
                    };
                    if loc.length == 0
                        || loc.length as usize
                            > mersync_core::MAX_METADATA.max(mersync_core::MAX_CHUNK)
                        || loc
                            .offset
                            .checked_add(loc.length as u64)
                            .is_none_or(|n| n > crate::pack::MAX_PACK_BYTES)
                        || entries.last().is_some_and(|(last, _)| *last >= id)
                    {
                        return Err(bad());
                    }
                    entries.push((id, loc));
                }
                Ok(Self::Leaf(entries))
            }
            b'B' if bytes.len() == 1 + 16 * 33 => {
                let mut children = [None; 16];
                for (slot, r) in bytes[1..].chunks_exact(33).enumerate() {
                    match r[0] {
                        0 if r[1..].iter().all(|b| *b == 0) => {}
                        1 => children[slot] = Some(Id(r[1..].try_into().unwrap())),
                        _ => return Err(bad()),
                    }
                }
                Ok(Self::Branch(children))
            }
            _ => Err(bad()),
        }
    }
    fn encode(&self) -> Vec<u8> {
        let mut bytes = vec![];
        match self {
            Self::Leaf(entries) => {
                bytes.push(b'L');
                for (id, loc) in entries {
                    bytes.extend_from_slice(&id.0);
                    bytes.extend_from_slice(&loc.pack.0);
                    bytes.extend_from_slice(&loc.offset.to_be_bytes());
                    bytes.extend_from_slice(&loc.length.to_be_bytes());
                }
            }
            Self::Branch(children) => {
                bytes.push(b'B');
                for child in children {
                    bytes.push(u8::from(child.is_some()));
                    bytes.extend_from_slice(&child.unwrap_or(Id([0; 32])).0);
                }
            }
        }
        bytes
    }
}

impl Store {
    fn read_lookup(&self, id: Id) -> Result<LookupNode> {
        LookupNode::decode(
            &bounded_read(&self.root.join(lookup_url(id)), MAX_LOOKUP_BYTES)?,
            id,
        )
    }

    fn write_lookup(&self, node: LookupNode) -> Result<Id> {
        let bytes = node.encode();
        let id = lookup_id(&bytes);
        let path = self.root.join(lookup_url(id));
        if !path.exists() {
            atomic_write(&path, &bytes)?;
        }
        Ok(id)
    }
    /// Copy only the radix paths affected by this batch. Unchanged pages keep their hashes.
    fn insert_lookup(
        &self,
        root: Option<Id>,
        entries: &[(Id, Location)],
        depth: usize,
    ) -> Result<Id> {
        if depth > 64 {
            return Err(invalid("lookup depth limit"));
        }
        let node = root
            .map(|id| self.read_lookup(id))
            .transpose()?
            .unwrap_or(LookupNode::Leaf(vec![]));
        let (mut children, entries) = match node {
            LookupNode::Leaf(old) => {
                let mut merged: BTreeMap<_, _> = old.into_iter().collect();
                merged.extend(entries.iter().copied());
                let entries: Vec<_> = merged.into_iter().collect();
                if entries.len() <= LEAF_ENTRIES {
                    return self.write_lookup(LookupNode::Leaf(entries));
                }
                ([None; 16], entries)
            }
            LookupNode::Branch(children) => (children, entries.to_vec()),
        };
        if depth == 64 {
            return Err(invalid("lookup depth limit"));
        }
        let mut groups: [Vec<(Id, Location)>; 16] = Default::default();
        for entry in entries {
            groups[LookupNode::slot(entry.0, depth)].push(entry);
        }
        for (slot, group) in groups.iter().enumerate() {
            if !group.is_empty() {
                children[slot] = Some(self.insert_lookup(children[slot], group, depth + 1)?);
            }
        }
        self.write_lookup(LookupNode::Branch(children))
    }
    pub(super) fn commit_lookup(&self, root: Id) -> Result<()> {
        let list = bounded_read(&self.root.join(INDEX_LIST), crate::MAX_INDEX_LIST_BYTES)?;
        let generation = mersync_core::hash("lookup-generation", &list);
        atomic_write(
            &self.root.join(LOOKUP_REF),
            format!("{generation}\n{root}\n").as_bytes(),
        )
    }
    /// Build selective lookup pages for an existing store. Caller holds the writer lock.
    pub fn rebuild_lookup(&self) -> Result<Id> {
        if self.is_metadata() {
            return Err(invalid("not a published store"));
        }
        let mut root = None;
        let mut after = None;
        loop {
            let entries = self.pack_index().page(after, 4096)?;
            let Some((last, _)) = entries.last() else {
                break;
            };
            after = Some(*last);
            root = Some(self.insert_lookup(root, &entries, 0)?);
        }
        let root = match root {
            Some(root) => root,
            None => self.write_lookup(LookupNode::Leaf(vec![]))?,
        };
        self.commit_lookup(root)?;
        Ok(root)
    }
    /// Recover after an interrupted publication.
    pub(super) fn ensure_lookup(&self) -> Result<Id> {
        let list = bounded_read(&self.root.join(INDEX_LIST), crate::MAX_INDEX_LIST_BYTES)?;
        let generation = mersync_core::hash("lookup-generation", &list);
        match bounded_read(&self.root.join(LOOKUP_REF), 130) {
            Ok(bytes) => {
                let (old, root) = parse_lookup_ref(&bytes)?;
                if old == generation {
                    return Ok(root);
                }
            }
            Err(mersync_core::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        self.rebuild_lookup()
    }
    pub(super) fn extend_lookup(&self, root: Id, entries: &[(Id, Location)]) -> Result<()> {
        self.commit_lookup(self.insert_lookup(Some(root), entries, 0)?)
    }
    /// Discard lookup pages unreachable from the current root, under the writer lock.
    pub(super) fn prune_lookup(&self, root: Id) -> Result<()> {
        let mut live = BTreeSet::new();
        let mut pending = vec![(root, 0)];
        while let Some((id, depth)) = pending.pop() {
            if depth > 64 {
                return Err(invalid("lookup depth limit"));
            }
            if !live.insert(id) {
                continue;
            }
            if let LookupNode::Branch(children) = self.read_lookup(id)? {
                pending.extend(children.into_iter().flatten().map(|id| (id, depth + 1)));
            }
        }
        let dir = self.root.join("v1/lookup");
        let mut paths = Vec::new();
        let mut shards = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            let shard = name.to_str().is_some_and(|s| {
                s.len() == 2
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            });
            if shard && entry.file_type()?.is_dir() {
                for child in std::fs::read_dir(&path)? {
                    paths.push(child?.path());
                }
                shards.push(path);
            }
        }
        for path in paths {
            let keep = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse().ok())
                .is_some_and(|id| live.contains(&id));
            if !keep {
                crate::remove_if_present(&path)?;
            }
        }
        for shard in shards {
            crate::sync_dir(&shard)?;
            if std::fs::read_dir(&shard)?.next().is_none() {
                std::fs::remove_dir(&shard)?;
            }
        }
        crate::sync_dir(&dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn find(store: &Store, mut root: Id, wanted: Id) -> Location {
        for depth in 0..=64 {
            match store.read_lookup(root).unwrap() {
                LookupNode::Leaf(entries) => {
                    return entries.into_iter().find(|(id, _)| *id == wanted).unwrap().1;
                }
                LookupNode::Branch(children) => {
                    root = children[LookupNode::slot(wanted, depth)].unwrap()
                }
            }
        }
        panic!("lookup too deep")
    }
    #[test]
    fn gc_prunes_sharded_pages_and_empty_directories() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let root = store.write_lookup(LookupNode::Leaf(vec![])).unwrap();
        let dead = Id([0; 32]);
        let path = t.path().join(lookup_url(dead));
        atomic_write(&path, b"obsolete").unwrap();
        store.prune_lookup(root).unwrap();
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
        assert!(t.path().join(lookup_url(root)).is_file());
    }

    #[test]
    fn bounded_pages_split_and_copy_only_changed_paths() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let entries: Vec<_> = (0..5000u64)
            .map(|n| {
                (
                    mersync_core::data_id(&n.to_be_bytes()),
                    Location {
                        pack: Id([1; 32]),
                        offset: n * 8,
                        length: 8,
                    },
                )
            })
            .collect();
        let root = store.insert_lookup(None, &entries, 0).unwrap();
        for (id, loc) in &entries {
            assert_eq!(find(&store, root, *id), *loc);
        }
        let (id, mut loc) = entries[0];
        loc.pack = Id([2; 32]);
        let next = store.insert_lookup(Some(root), &[(id, loc)], 0).unwrap();
        assert_eq!(find(&store, root, id), entries[0].1);
        assert_eq!(find(&store, next, id), loc);
        let (LookupNode::Branch(a), LookupNode::Branch(b)) = (
            store.read_lookup(root).unwrap(),
            store.read_lookup(next).unwrap(),
        ) else {
            panic!()
        };
        assert_eq!(a.iter().zip(b.iter()).filter(|(a, b)| a != b).count(), 1);
        for entry in std::fs::read_dir(t.path().join("v1/lookup")).unwrap() {
            for page in std::fs::read_dir(entry.unwrap().path()).unwrap() {
                assert!(page.unwrap().metadata().unwrap().len() <= MAX_LOOKUP_BYTES as u64);
            }
        }
        store.prune_lookup(next).unwrap();
        assert!(!t.path().join(lookup_url(root)).exists());
        for (wanted, old_loc) in entries {
            assert_eq!(
                find(&store, next, wanted),
                if wanted == id { loc } else { old_loc }
            );
        }
    }
    #[test]
    fn publication_recovers_a_stale_lookup_generation() {
        let t = tempfile::tempdir().unwrap();
        let store = Store::new(t.path()).unwrap();
        let _guard = store.writer_lock().unwrap();
        let a = store.put_data(b"first").unwrap();
        let old = std::fs::read(t.path().join(LOOKUP_REF)).unwrap();
        let b = store.put_data(b"second").unwrap();
        // Simulate interruption after the pack index list became durable but
        // before the new lookup pointer was committed.
        atomic_write(&t.path().join(LOOKUP_REF), &old).unwrap();
        let c = store.put_data(b"third").unwrap();
        let (_, root) =
            parse_lookup_ref(&std::fs::read(t.path().join(LOOKUP_REF)).unwrap()).unwrap();
        for id in [a, b, c] {
            assert_eq!(find(&store, root, id), store.locate(id).unwrap().unwrap());
        }
    }

    #[test]
    fn lookup_validation_rejects_corruption_and_bad_records() {
        let node = LookupNode::Leaf(vec![(
            Id([1; 32]),
            Location {
                pack: Id([2; 32]),
                offset: 0,
                length: 8,
            },
        )]);
        let mut bytes = node.encode();
        assert!(LookupNode::decode(&bytes, lookup_id(&bytes)).is_ok());
        assert!(LookupNode::decode(&bytes, Id([0; 32])).is_err());
        bytes[73..77].fill(0);
        assert!(LookupNode::decode(&bytes, lookup_id(&bytes)).is_err());
        let oversized = vec![b'L'; MAX_LOOKUP_BYTES + RECORD];
        assert!(LookupNode::decode(&oversized, lookup_id(&oversized)).is_err());
        let mut branch = LookupNode::Branch([None; 16]).encode();
        branch[1] = 2;
        assert!(LookupNode::decode(&branch, lookup_id(&branch)).is_err());
        assert!(parse_lookup_ref(b"bad").is_err());
    }
}
