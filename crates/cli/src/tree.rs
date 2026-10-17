//! `mersync tree`: a snapshot's Merkle tree, or one file or directory of it.
use crate::fmt::{bytes, plural};
use mersync_core::{Id, Kind, Object, Result, invalid};
use mersync_sync::tree;
use mersync_transport::Source;
use serde_json::json;
use std::path::{Path, PathBuf};

/// One node of the Merkle tree as printed by `tree`.
pub struct Node {
    /// Entry name within its directory (absent for pages and chunk nodes).
    name: Option<String>,
    kind: &'static str,
    id: Id,
    detail: String,
    children: Vec<Node>,
}
pub struct TreeOptions {
    /// List files, not only directories.
    pub files: bool,
    /// Show directory pages as nodes (the raw Merkle structure).
    pub pages: bool,
    /// Show chunk lists and chunks below files.
    pub chunks: bool,
    pub full_hashes: bool,
    pub depth: Option<usize>,
}
impl TreeOptions {
    fn hash(&self, id: &Id) -> String {
        let h = id.to_string();
        if self.full_hashes {
            h
        } else {
            h[..12].to_owned()
        }
    }
}
fn leaf(name: Option<String>, kind: &'static str, id: Id, detail: String) -> Node {
    Node {
        name,
        kind,
        id,
        detail,
        children: vec![],
    }
}
fn snapshot_node(source: &mut dyn Source, id: Id, below: Node) -> Result<Node> {
    let (_, params, hardlinks) = tree::snapshot_details(source, id)?;
    let mut node = leaf(
        None,
        "snapshot",
        id,
        format!(
            "chunks {}-{}, mask {} bits{}",
            bytes(params.min),
            bytes(params.max),
            params.mask_bits,
            if hardlinks { ", hardlinks" } else { "" }
        ),
    );
    node.children.push(below);
    Ok(node)
}
/// A directory: its subdirectories (and files if requested), or with `pages` its raw
/// page objects. `level` counts directory levels below the shown root.
fn dir_node(
    source: &mut dyn Source,
    id: Id,
    name: Option<String>,
    level: usize,
    opt: &TreeOptions,
) -> Result<Node> {
    let expand = opt.depth.is_none_or(|d| level < d);
    if opt.pages {
        let Object::Directory { entries, pages, .. } = source.object(id)? else {
            return Err(invalid("expected Directory"));
        };
        let kind = if name.is_some() { "dir" } else { "page" };
        let detail = if pages.is_empty() {
            plural(entries.len() as u64, "entry")
        } else {
            plural(pages.len() as u64, "page")
        };
        let mut node = leaf(name, kind, id, detail);
        if expand {
            for page in pages {
                node.children
                    .push(dir_node(source, page, None, level, opt)?);
            }
            for e in entries {
                node.children.push(entry_node(source, e, level, opt)?);
            }
        }
        return Ok(node);
    }
    // Prefetching would fetch file objects that a directories-only view never shows.
    let mut dir = tree::Directory::open(source, id, opt.files)?;
    let (mut files, mut dirs, mut children) = (0u64, 0u64, vec![]);
    let mut parents = std::collections::BTreeSet::new();
    while let Some(e) = dir.next(source)? {
        match e.kind {
            Kind::Directory => dirs += 1,
            Kind::File => files += 1,
        }
        if let Some((parent, _)) = e.name.rsplit_once('/') {
            parents.insert(parent.to_owned());
        }
        if expand && (e.kind == Kind::Directory || opt.files) {
            children.push(entry_node(source, e, level, opt)?);
        }
    }
    // A directory published at the depth limit lists its whole subtree; its
    // subdirectories' contents appear in that listing rather than below them.
    for child in &mut children {
        if child.name.as_ref().is_some_and(|n| parents.contains(n)) {
            child.detail = "contents listed in its parent".into();
        }
    }
    let mut detail = format!("{}, {}", plural(dirs, "directory"), plural(files, "file"));
    if !parents.is_empty() {
        detail += " in its whole subtree";
    }
    let mut node = leaf(name, "dir", id, detail);
    node.children = children;
    Ok(node)
}
fn entry_node(
    source: &mut dyn Source,
    e: mersync_core::Entry,
    level: usize,
    opt: &TreeOptions,
) -> Result<Node> {
    let mut node = match e.kind {
        Kind::Directory => dir_node(source, e.id, Some(e.name), level + 1, opt)?,
        Kind::File => file_node(source, e.id, Some(e.name), opt.chunks, opt)?,
    };
    if let Some(anchor) = e.hardlink {
        node.detail += &format!(", linked to {anchor}");
    }
    Ok(node)
}
fn file_node(
    source: &mut dyn Source,
    id: Id,
    name: Option<String>,
    chunks: bool,
    opt: &TreeOptions,
) -> Result<Node> {
    let file = tree::file(source, id)?;
    let mut node = leaf(name, "file", id, bytes(file.size));
    if chunks {
        node.detail += &format!(", digest {}", opt.hash(&file.digest));
        if let Some(tree) = file.tree {
            node.children.push(chunk_node(source, tree, &mut 0)?);
        }
    }
    Ok(node)
}
/// A chunk list node; `offset` tracks each chunk's byte position in the file.
fn chunk_node(source: &mut dyn Source, id: Id, offset: &mut u64) -> Result<Node> {
    let Object::ChunkListNode { leaves, branches } = source.object(id)? else {
        return Err(invalid("expected chunk list"));
    };
    let mut node = leaf(
        None,
        "chunks",
        id,
        plural((leaves.len() + branches.len()) as u64, "entry"),
    );
    for b in branches {
        node.children.push(chunk_node(source, b.id, offset)?);
    }
    for c in leaves {
        let detail = format!("{} at {offset}", bytes(c.length));
        *offset += c.length;
        node.children.push(leaf(None, "chunk", c.id, detail));
    }
    Ok(node)
}
/// `path` given on the command line, as a path relative to the tree root: relative
/// paths start at the current directory's position inside the tree.
pub fn path_in_tree(output: &Path, cwd: &Path, path: &Path) -> Result<PathBuf> {
    let outside = || {
        invalid(format!(
            "{} is outside {}",
            path.display(),
            output.display()
        ))
    };
    let start = if path.is_absolute() {
        PathBuf::new()
    } else {
        cwd.canonicalize()?
            .strip_prefix(output)
            .map_err(|_| outside())?
            .to_owned()
    };
    let path = if path.is_absolute() {
        path.strip_prefix(output).map_err(|_| outside())?
    } else {
        path
    };
    let mut parts: Vec<std::ffi::OsString> = start.iter().map(Into::into).collect();
    for component in path.components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part.into()),
            std::path::Component::ParentDir => {
                parts.pop().ok_or_else(outside)?;
            }
            _ => {}
        }
    }
    Ok(parts.iter().collect())
}
/// Show `path` (relative to the snapshot root) of snapshot `id`.
pub fn tree_of(source: &mut dyn Source, id: Id, path: &Path, opt: &TreeOptions) -> Result<Node> {
    let (root, _) = tree::snapshot(source, id)?;
    let parts: Vec<&str> = path
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(p) => p.to_str(),
            _ => None,
        })
        .collect();
    if parts.is_empty() {
        let node = dir_node(source, root, Some("/".into()), 0, opt)?;
        return snapshot_node(source, id, node);
    }
    let missing = || invalid(format!("{} is not in snapshot {id}", path.display()));
    let (mut dir, mut rest) = (root, parts.join("/"));
    loop {
        // An entry may name the whole remaining path (inside a listing published at the
        // depth limit) or a directory to descend into.
        let mut listing = tree::Directory::open(source, dir, false)?;
        let mut next = None;
        while let Some(e) = listing.next(source)? {
            if e.name == rest {
                return match e.kind {
                    Kind::File => {
                        file_node(source, e.id, Some(path.display().to_string()), true, opt)
                    }
                    Kind::Directory => {
                        dir_node(source, e.id, Some(path.display().to_string()), 0, opt)
                    }
                };
            }
            if e.kind == Kind::Directory && rest.starts_with(&format!("{}/", e.name)) {
                next = Some(e);
            }
        }
        let e = next.ok_or_else(missing)?;
        rest = rest[e.name.len() + 1..].to_owned();
        dir = e.id;
    }
}
pub fn render_tree(
    node: &Node,
    prefix: &str,
    last: bool,
    top: bool,
    opt: &TreeOptions,
    out: &mut String,
) {
    let branch = if top {
        ""
    } else if last {
        "└── "
    } else {
        "├── "
    };
    let name = node
        .name
        .as_deref()
        .map_or(String::new(), |n| format!("{n}  "));
    out.push_str(&format!(
        "{prefix}{branch}{name}{} {}  {}\n",
        node.kind,
        opt.hash(&node.id),
        node.detail
    ));
    let prefix = if top {
        prefix.to_owned()
    } else {
        format!("{prefix}{}", if last { "    " } else { "│   " })
    };
    for (i, child) in node.children.iter().enumerate() {
        render_tree(
            child,
            &prefix,
            i + 1 == node.children.len(),
            false,
            opt,
            out,
        );
    }
}
pub fn tree_json(node: &Node) -> serde_json::Value {
    json!({
        "name": node.name,
        "kind": node.kind,
        "id": node.id,
        "detail": node.detail,
        "children": node.children.iter().map(tree_json).collect::<Vec<_>>(),
    })
}
