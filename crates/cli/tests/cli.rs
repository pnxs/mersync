use mersync_sync::STATE_DIR;
use std::{fs, path::Path, process::Command};

/// Run mersync in `cwd`; returns stdout, panicking with stderr on failure.
fn mersync(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "mersync {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}
/// Run mersync with `--json` and parse its output.
fn json(cwd: &Path, args: &[&str]) -> serde_json::Value {
    let out = mersync(cwd, &[&["--json"], args].concat());
    serde_json::from_str(&out).unwrap()
}
/// Run mersync expecting failure; returns stderr.
fn fails(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "mersync {args:?} unexpectedly succeeded"
    );
    String::from_utf8(out.stderr).unwrap()
}
fn file_url(store: &Path) -> String {
    format!("file://{}", store.to_str().unwrap().replace(' ', "%20"))
}

#[test]
fn read_only_commands_do_not_create_a_store() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    let id = "0".repeat(64);
    fails(cwd, &["inspect", "typo", &id]);
    fails(cwd, &["tree", "--store", "typo"]);
    assert!(!cwd.join("typo").exists());
}

#[test]
fn publish_diff_inspect_gc_and_help_print_text() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"a").unwrap();
    let published = mersync(cwd, &["store", "publish", "source", "repo"]);
    assert!(published.starts_with("Published snapshot "), "{published}");
    let a = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    fs::write(cwd.join("source/file"), b"b").unwrap();
    let b = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        mersync(cwd, &["diff", "repo", &a, &b]),
        "~ file\n1 change\n"
    );
    let diff = json(cwd, &["diff", "repo", &a, &b]);
    assert_eq!(diff["changes"][0]["operation"], "UPDATE");
    assert!(mersync(cwd, &["inspect", "repo", &b]).starts_with("Snapshot\n  root"));
    assert_eq!(json(cwd, &["inspect", "repo", &b])["type"], "snapshot");
    // Every publication is retained; releasing A makes its old file collectable.
    fs::remove_file(cwd.join("repo/private/retained").join(&a)).unwrap();
    assert!(mersync(cwd, &["gc", "repo"]).contains("--apply"));
    assert_eq!(json(cwd, &["gc", "repo"])["dry_run"], true);
    assert!(mersync(cwd, &["gc", "repo", "--apply"]).starts_with("Removed "));
    assert_eq!(mersync(cwd, &["gc", "repo"]), "Nothing to remove.\n");
    let tree = mersync(cwd, &["tree", "--store", "repo", "--snapshot", &b]);
    assert!(
        tree.starts_with(&format!("snapshot {}", &b[..12])),
        "{tree}"
    );
    assert!(
        tree.contains("0 directories, 1 file") && !tree.contains("file "),
        "{tree}"
    );
    let files = mersync(cwd, &["tree", "--store", "repo", "--files"]);
    assert!(
        files.contains("file  file ") && !files.contains("chunk "),
        "{files}"
    );
    let file = mersync(cwd, &["tree", "--store", "repo", "--full-hashes", "file"]);
    assert!(
        file.starts_with("file  file ") && file.contains("chunk "),
        "{file}"
    );
    assert!(file.contains("1 B at 0"), "{file}");
    assert!(fails(cwd, &["tree", "--store", "repo", "missing"]).contains("is not in snapshot"));
    // A store published with a depth limit lists deep paths in one directory.
    fs::create_dir_all(cwd.join("deep/x/y")).unwrap();
    fs::write(cwd.join("deep/x/y/z"), b"z").unwrap();
    mersync(
        cwd,
        &["-q", "store", "publish", "--max-depth", "1", "deep", "flat"],
    );
    let listing = mersync(cwd, &["tree", "--store", "flat", "--files"]);
    assert!(listing.contains("y/z  file "), "{listing}");
    assert!(listing.contains("in its whole subtree"), "{listing}");
    let deep = mersync(cwd, &["tree", "--store", "flat", "x/y/z"]);
    assert!(
        deep.starts_with("x/y/z  file ") && deep.contains("chunk "),
        "{deep}"
    );
    assert!(
        fails(
            cwd,
            &["store", "publish", "--max-depth", "0", "deep", "flat"]
        )
        .contains("0")
    );
    assert_eq!(json(cwd, &["tree", "--store", "repo"])["kind"], "snapshot");
    let help = mersync(cwd, &["--help"]);
    for command in ["clone", "sync", "export", "store", "inspect"] {
        assert!(help.contains(command), "{help}");
    }
    let help = mersync(cwd, &["store", "publish", "--help"]);
    assert!(help.contains("mersync store publish"));
    assert!(help.contains("--verify-existing") && help.contains("--name"));
    assert!(fails(cwd, &["publish", "source", "repo"]).contains("unrecognized subcommand"));
}

#[test]
fn clone_preserves_hardlinks_without_linking_identical_independent_files() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let (cwd, src) = (t.path(), t.path().join("source"));
    fs::create_dir_all(src.join("nested")).unwrap();
    fs::write(src.join("original"), vec![7; 1024 * 1024]).unwrap();
    fs::hard_link(src.join("original"), src.join("nested/alias")).unwrap();
    fs::copy(src.join("original"), src.join("independent")).unwrap();
    let root = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(json(cwd, &["inspect", "repo", &root])["hardlinks"], true);
    let cloned = json(cwd, &["clone", &file_url(&cwd.join("repo")), "output"]);
    assert_eq!(cloned["result"]["bytes_written"], 2 * 1024 * 1024);
    let output = cwd.join("output");
    let original = fs::metadata(output.join("original")).unwrap();
    let alias = fs::metadata(output.join("nested/alias")).unwrap();
    let independent = fs::metadata(output.join("independent")).unwrap();
    assert_eq!(original.ino(), alias.ino());
    assert_ne!(original.ino(), independent.ino());
    assert_eq!(original.nlink(), 2);
    let verified = mersync(cwd, &["-C", "output", "verify"]);
    assert_eq!(
        verified,
        format!(
            "{} matches snapshot {root}\n",
            output.canonicalize().unwrap().display()
        )
    );
}

#[test]
fn sync_statistics_respect_output_switches() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"payload").unwrap();
    mersync(cwd, &["store", "publish", "source", "repo"]);
    let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(cwd)
        .args(["clone", &file_url(&cwd.join("repo")), "data"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("sync ["), "{stderr}");
    assert!(stderr.contains("complete"), "{stderr}");
    assert!(stderr.contains("1 changed files"), "{stderr}");
    for flag in ["--no-progress", "--quiet", "--json"] {
        let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
            .current_dir(cwd.join("data"))
            .args(["sync", flag])
            .output()
            .unwrap();
        assert!(out.status.success());
        assert!(out.stderr.is_empty(), "{flag}: {:?}", out.stderr);
        if flag == "--quiet" {
            assert!(out.stdout.is_empty());
        } else if flag == "--json" {
            let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(value["progress"]["phase"], "complete");
        } else {
            assert!(
                String::from_utf8(out.stdout)
                    .unwrap()
                    .contains("up to date")
            );
        }
    }
}

#[test]
fn quiet_prints_nothing_and_debug_traces_store_reads() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"payload").unwrap();
    assert_eq!(
        mersync(cwd, &["-q", "store", "publish", "source", "repo"]),
        ""
    );
    let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(cwd)
        .args(["--debug", "clone", &file_url(&cwd.join("repo")), "data"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let traces = String::from_utf8(out.stderr).unwrap();
    assert!(traces.contains("v1/refs/latest [whole file]"), "{traces}");
    assert!(
        traces.contains("(chunks)") && traces.contains("bytes="),
        "{traces}"
    );
    assert!(
        !traces.contains("\u{1b}["),
        "no colours when stderr is not a terminal"
    );
    assert!(
        String::from_utf8(out.stdout)
            .unwrap()
            .starts_with("Installed ")
    );
    assert_eq!(mersync(&cwd.join("data"), &["--quiet", "sync"]), "");
    assert!(fails(cwd, &["--quiet", "--json", "-C", "data", "status"]).contains("cannot be used"));
    assert!(fails(cwd, &["--debug=loud", "-C", "data", "status"]).contains("loud"));
}

#[test]
fn clone_then_sync_update_rollback_and_export() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    let (src, repo, output) = (
        cwd.join("source"),
        cwd.join("repo with spaces"),
        cwd.join("installed"),
    );
    fs::create_dir(&src).unwrap();
    fs::write(src.join("hello"), b"old").unwrap();
    fs::write(src.join("removed"), b"removed").unwrap();
    fs::write(src.join("stable"), b"unchanged").unwrap();
    let mut big = mersync_testkit::pseudo_random(123, 2 * 1024 * 1024);
    fs::write(src.join("big"), &big).unwrap();
    let publish = || {
        json(cwd, &["store", "publish", "source", "repo with spaces"])["root"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let from = publish();
    let cloned = mersync(cwd, &["clone", &file_url(&repo), "installed"]);
    assert!(cloned.starts_with("Installed "), "{cloned}");
    assert!(cloned.contains(&output.canonicalize().unwrap().display().to_string()));
    assert!(cloned.contains("read from the store"), "{cloned}");
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"old");
    assert!(fails(cwd, &["clone", &file_url(&repo), "installed"]).contains("already follows"));
    let stable_inode = fs::metadata(output.join("stable")).unwrap().ino();
    fs::write(src.join("hello"), b"new").unwrap();
    fs::remove_file(src.join("removed")).unwrap();
    big.insert(1024, 17);
    fs::write(src.join("big"), &big).unwrap();
    let to = publish();
    // Later syncs run inside the directory without arguments.
    let update = json(&output, &["sync"]);
    assert!(update["http"]["chunk_bytes"].as_u64().unwrap() < big.len() as u64 / 2);
    assert_eq!(fs::read(output.join("big")).unwrap(), big);
    assert_eq!(
        fs::metadata(output.join("stable")).unwrap().ino(),
        stable_inode
    );
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"new");
    assert!(!output.join("removed").exists());
    mersync(&output, &["verify"]);
    // Inside a directory, `tree` shows the installed snapshot.
    assert!(mersync(&output, &["tree"]).starts_with(&format!("snapshot {}", &to[..12])));
    let big_chunks = mersync(&output, &["tree", "big"]);
    assert!(big_chunks.starts_with("big  file ") && big_chunks.contains(" at 0"));
    assert!(mersync(&output, &["sync", "--target", &to]).contains("is up to date"));
    mersync(&output, &["sync", "--target", &from]);
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"old");
    let state_names: std::collections::BTreeSet<_> = fs::read_dir(output.join(STATE_DIR))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| !n.ends_with("-wal") && !n.ends_with("-shm"))
        .collect();
    assert_eq!(
        state_names,
        [
            "config.json",
            "lock",
            "metadata.db",
            "metadata.lock",
            "root"
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    );
    let cache = mersync_store::Store::metadata(output.join(STATE_DIR)).unwrap();
    // Only the installed snapshot is kept, not every snapshot synced before.
    assert_eq!(cache.retained().unwrap(), vec![from.parse().unwrap()]);
    let metadata_bytes: u64 = cache
        .metadata_objects()
        .unwrap()
        .iter()
        .map(|(_, n)| n)
        .sum();
    assert!(metadata_bytes < big.len() as u64 / 100);
    // The directory records itself relative to .mersync, so it can be moved.
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(output.join(STATE_DIR).join("config.json")).unwrap())
            .unwrap();
    assert_eq!(config["output"], "..");
    let output = cwd.join("moved");
    fs::rename(cwd.join("installed"), &output).unwrap();
    assert!(mersync(&output, &["sync", "--target", &to]).contains("Updated"));
    mersync(&output, &["verify"]);
    let status = mersync(&output, &["status"]);
    assert!(status.contains(&output.canonicalize().unwrap().display().to_string()));
    let exported = mersync(
        &output,
        &["export", "--from", &from, "--target", &to, "../package"],
    );
    assert!(exported.starts_with("Exported "), "{exported}");
    let package = cwd.join("package");
    assert_eq!(fs::read(package.join("files/hello")).unwrap(), b"new");
    let report: serde_json::Value =
        serde_json::from_slice(&fs::read(package.join("changes.json")).unwrap()).unwrap();
    assert!(
        report["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["operation"] == "DELETE" && c["path"] == "removed")
    );
}

#[test]
fn http_sync_discovers_the_directory_from_subdirectories() {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::Duration,
    };
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    let (src, repo, output) = (cwd.join("source"), cwd.join("repo"), cwd.join("installed"));
    fs::create_dir(&src).unwrap();
    fs::write(src.join("hello"), b"hello").unwrap();
    fs::create_dir(src.join("sub")).unwrap();
    let root = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    mersync(cwd, &["store", "tag", "repo", "release-1"]);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = stop.clone();
    let server = thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let mut request = Vec::new();
                    let mut byte = [0];
                    while !request.ends_with(b"\r\n\r\n") {
                        if stream.read(&mut byte).unwrap_or(0) == 0 {
                            break;
                        }
                        request.push(byte[0]);
                    }
                    let request = String::from_utf8(request).unwrap();
                    let path = request.split_whitespace().nth(1).unwrap();
                    let Ok(body) = fs::read(repo.join(path.trim_start_matches('/'))) else {
                        write!(stream, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                        continue;
                    };
                    // Packs are read with single byte ranges, as nginx serves them.
                    let range = request.lines().find_map(|l| {
                        let (a, b) = l.strip_prefix("range: bytes=")?.split_once('-')?;
                        Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?))
                    });
                    let (status, body) = match range {
                        Some((a, b)) => ("206 Partial Content", &body[a..=b]),
                        None => ("200 OK", &body[..]),
                    };
                    write!(
                        stream,
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .unwrap();
                    stream.write_all(body).unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5))
                }
                Err(e) => panic!("{e}"),
            }
        }
    });
    assert!(fails(cwd, &["init", "installed", "--url", &url]).contains("--allow-http"));
    let init = mersync(cwd, &["init", "installed", "--url", &url, "--allow-http"]);
    assert!(init.contains("mersync sync"), "{init}");
    let empty = json(&output, &["status"]);
    assert!(empty["active"].is_null());
    assert_eq!(empty["url"], url.as_str());
    assert!(fails(&output, &["diff"]).contains("no snapshot installed yet"));
    let first = mersync(&output, &["sync", "--target", "release-1"]);
    let second = json(&output.join("sub"), &["sync"]);
    let versions = json(&output, &["store", "versions"]);
    assert_eq!(versions["versions"][0]["snapshot"], root);
    assert_eq!(versions["versions"][0]["refs"][0]["name"], "release-1");
    assert_eq!(
        json(cwd, &["-C", "installed/sub", "store", "versions"]),
        versions
    );
    assert_eq!(
        json(cwd, &["store", "versions", "--url", &url, "--allow-http"]),
        versions
    );
    assert_eq!(
        json(cwd, &["store", "versions", &url, "--allow-http"]),
        versions
    );
    assert_eq!(
        json(&output, &["store", "refs"])["refs"][0]["name"],
        "release-1"
    );
    // An explicit source overrides the configured URL.
    mersync(cwd, &["store", "init", "another"]);
    let another = file_url(&cwd.join("another"));
    assert_eq!(
        json(&output, &["store", "versions", "--url", &another])["versions"],
        serde_json::json!([])
    );
    // Catalog updates are visible without syncing the working tree again.
    fs::write(src.join("hello"), b"updated").unwrap();
    let newer = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        json(&output, &["store", "versions"])["versions"][0]["snapshot"],
        newer
    );
    // Preview discovers the configured HTTP source from a subdirectory, pins
    // latest, and reports chunk details without changing the installed snapshot.
    let preview = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(output.join("sub"))
        .args(["--debug=trace", "diff", "--verbose"])
        .output()
        .unwrap();
    assert!(
        preview.status.success(),
        "{}",
        String::from_utf8_lossy(&preview.stderr)
    );
    let text = String::from_utf8(preview.stdout).unwrap();
    assert!(text.contains("~ hello"), "{text}");
    assert!(text.contains("1/1 different"), "{text}");
    let trace = String::from_utf8(preview.stderr).unwrap();
    assert!(!trace.contains("(chunks)"), "{trace}");
    assert!(!trace.contains("(prefetch)"), "{trace}");
    let preview = json(&output.join("sub"), &["diff", "--verbose"]);
    assert_eq!(preview["from"], root);
    assert_eq!(preview["to"], newer);
    assert_eq!(preview["chunk_summary"]["different_bytes"], 7);
    assert_eq!(preview["changes"][0]["path"], "hello");
    assert_eq!(
        json(
            cwd,
            &["-C", "installed/sub", "diff", "-v", "--target", &newer]
        ),
        preview
    );
    assert_eq!(
        json(&output, &["diff", "--target", "release-1"])["changes"],
        serde_json::json!([])
    );
    assert_eq!(json(&output, &["status"])["active"], root);
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"hello");
    assert!(!output.join(".mersync/journal.json").exists());
    assert!(fails(cwd, &["diff", "repo"]).contains("required"));
    assert!(
        fails(cwd, &["diff", "repo", &root, &newer, "--target", "latest"])
            .contains("cannot be used")
    );
    mersync(cwd, &["store", "forget", "repo", &root, "--apply"]);
    mersync(cwd, &["store", "untag", "repo", "release-1", "--apply"]);
    assert_eq!(
        json(&output, &["store", "versions"])["versions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    fs::remove_file(cwd.join("repo/v1/refs/catalog.json")).unwrap();
    assert!(fails(&output, &["store", "versions"]).contains("store reindex"));
    mersync(cwd, &["store", "reindex", "repo"]);
    assert_eq!(
        json(&output, &["store", "versions"])["versions"][0]["snapshot"],
        newer
    );
    stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
    assert!(first.contains("downloaded in"), "{first}");
    assert_eq!(second["result"]["unchanged"], true);
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"hello");
    let status = mersync(&output.join("sub"), &["status"]);
    assert!(status.contains(&format!("Snapshot   {root}")), "{status}");
    assert!(!status.contains("interrupted"));
    // Re-running init keeps the configured store and installed files.
    mersync(&output, &["init"]);
    assert_eq!(json(&output, &["status"])["url"], url.as_str());
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"hello");
    mersync(cwd, &["-C", "installed/sub", "verify"]);
    // A nested mersync directory is found before its parent.
    mersync(&output, &["init", "nested"]);
    fs::create_dir(output.join("nested/child")).unwrap();
    let nested = json(&output.join("nested/child"), &["status"]);
    assert!(nested["active"].is_null());
    assert_eq!(
        nested["output"],
        output
            .join("nested")
            .canonicalize()
            .unwrap()
            .to_str()
            .unwrap()
    );
    assert!(fails(&output.join("nested"), &["sync"]).contains("no store configured"));
    assert!(fails(&src, &["status"]).contains("not inside a mersync directory"));
}

#[test]
fn manage_store_retention_and_cleanup() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    assert!(fails(cwd, &["store", "status", "missing"]).contains("not a published store"));
    assert!(!cwd.join("missing").exists());
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"old content").unwrap();
    let a = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    fs::write(cwd.join("source/file"), b"new content").unwrap();
    let b = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    let status = json(cwd, &["store", "status", "repo"]);
    assert_eq!(status["latest"], b);
    assert_eq!(status["retained"], 2);
    assert!(status["objects"].as_u64().unwrap() > 0);
    assert!(status["bytes"].as_u64().unwrap() > 0);
    assert_eq!(status["pending"], false);
    let versions = json(cwd, &["store", "versions", "repo"]);
    assert_eq!(versions["versions"].as_array().unwrap().len(), 2);
    assert_eq!(versions["versions"][0]["snapshot"], b);
    assert_eq!(
        versions["versions"][0]["root"],
        json(cwd, &["inspect", "repo", &b])["root"]
    );
    assert!(fails(cwd, &["store", "forget", "repo", &b, "--apply"]).contains("latest"));
    assert_eq!(json(cwd, &["store", "forget", "repo", &a])["dry_run"], true);
    assert_eq!(json(cwd, &["store", "gc", "repo"])["objects"], 0);
    mersync(cwd, &["store", "forget", "repo", &a, "--apply"]);
    assert!(
        json(cwd, &["store", "gc", "repo"])["objects"]
            .as_u64()
            .unwrap()
            > 0
    );
    // A released snapshot can be protected again before collection.
    mersync(cwd, &["store", "retain", "repo", &a]);
    assert_eq!(json(cwd, &["store", "gc", "repo"])["objects"], 0);
    mersync(cwd, &["store", "forget", "repo", &a, "--apply"]);
    mersync(cwd, &["store", "gc", "repo", "--apply"]);
    assert!(fails(cwd, &["store", "retain", "repo", &a]).contains("missing object"));
    assert_eq!(json(cwd, &["store", "status", "repo"])["retained"], 1);
    assert_eq!(json(cwd, &["store", "gc", "repo"])["objects"], 0);
    mersync(cwd, &["clone", &file_url(&cwd.join("repo")), "copy"]);
    assert_eq!(fs::read(cwd.join("copy/file")).unwrap(), b"new content");
    assert!(mersync(cwd, &["store", "versions", "repo"]).contains("(latest)"));
    assert!(mersync(cwd, &["--quiet", "store", "status", "repo"]).is_empty());
}

#[test]
fn store_management_empty_pending_and_locked() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    let store = mersync_store::Store::new(cwd.join("repo")).unwrap();
    assert_eq!(json(cwd, &["store", "status", "repo"])["objects"], 0);
    assert_eq!(
        json(cwd, &["store", "status", "repo"])["latest"],
        serde_json::Value::Null
    );
    assert_eq!(
        json(cwd, &["store", "versions", "repo"])["versions"],
        serde_json::json!([])
    );
    let guard = store.writer_lock().unwrap();
    assert!(fails(cwd, &["store", "status", "repo"]).contains("lock busy"));
    drop(guard);
    store.pending(mersync_core::Id([1; 32])).unwrap();
    assert_eq!(json(cwd, &["store", "status", "repo"])["pending"], true);
    assert!(fails(cwd, &["store", "gc", "repo", "--apply"]).contains("unfinished"));
}

#[test]
fn named_versions_dates_targets_and_gc() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"release one").unwrap();
    let a = json(
        cwd,
        &["store", "publish", "source", "repo", "--name", "v1.0"],
    )["root"]
        .as_str()
        .unwrap()
        .to_owned();
    let refs = json(cwd, &["store", "refs", "repo"]);
    let first = &refs["refs"][0];
    assert_eq!(first["name"], "v1.0");
    assert_eq!(first["snapshot"], a);
    let created = first["created_at"].as_str().unwrap();
    assert!(created.ends_with('Z'));
    assert!(humantime::parse_rfc3339(created).is_ok());
    fs::write(cwd.join("source/file"), b"release two").unwrap();
    // Duplicate or unsafe names fail before changing latest.
    for name in ["v1.0", "../escape", "latest", "indexes", "a/b", &a] {
        fails(cwd, &["store", "publish", "source", "repo", "--name", name]);
        assert_eq!(json(cwd, &["store", "status", "repo"])["latest"], a);
    }
    let b = json(
        cwd,
        &["store", "publish", "source", "repo", "--name", "v2.0"],
    )["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        json(cwd, &["store", "tag", "repo", "stable", "v1.0"])["snapshot"],
        a
    );
    assert_eq!(json(cwd, &["store", "status", "repo"])["named_refs"], 3);
    let versions = json(cwd, &["store", "versions", "repo"]);
    assert_eq!(versions["versions"][0]["refs"][0]["name"], "v2.0");
    mersync(cwd, &["store", "forget", "repo", &a, "--apply"]);
    assert_eq!(json(cwd, &["store", "gc", "repo"])["objects"], 0);
    mersync(cwd, &["store", "gc", "repo", "--apply"]);
    let url = file_url(&cwd.join("repo"));
    mersync(cwd, &["clone", &url, "copy", "--target", "v1.0"]);
    assert_eq!(fs::read(cwd.join("copy/file")).unwrap(), b"release one");
    mersync(&cwd.join("copy"), &["sync", "--target", "v2.0"]);
    assert_eq!(fs::read(cwd.join("copy/file")).unwrap(), b"release two");
    mersync(
        &cwd.join("copy"),
        &["export", "--from", &b, "--target", "stable", "../package"],
    );
    assert_eq!(
        fs::read(cwd.join("package/files/file")).unwrap(),
        b"release one"
    );
    assert_eq!(
        json(cwd, &["store", "untag", "repo", "v1.0"])["dry_run"],
        true
    );
    assert_eq!(
        json(cwd, &["store", "refs", "repo"])["refs"][1]["created_at"],
        created
    );
    mersync(cwd, &["store", "untag", "repo", "v1.0", "--apply"]);
    assert_eq!(json(cwd, &["store", "gc", "repo"])["objects"], 0);
    mersync(cwd, &["store", "untag", "repo", "stable", "--apply"]);
    assert!(
        json(cwd, &["store", "gc", "repo"])["objects"]
            .as_u64()
            .unwrap()
            > 0
    );
    // Malformed refs must stop cleanup rather than lose their protection silently.
    fs::write(cwd.join("repo/v1/refs/names/broken"), b"{}").unwrap();
    fails(cwd, &["store", "gc", "repo", "--apply"]);
    fs::remove_file(cwd.join("repo/v1/refs/names/broken")).unwrap();
    mersync(cwd, &["store", "gc", "repo", "--apply"]);
    assert_eq!(json(cwd, &["store", "status", "repo"])["latest"], b);
}

#[test]
fn verbose_diff_reports_chunk_reuse_without_reading_payloads() {
    use std::os::unix::fs::PermissionsExt;
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    let src = cwd.join("source");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("edited"), b"AAAABBBBCCCC").unwrap();
    fs::write(src.join("metadata"), b"AAAABBBB").unwrap();
    fs::write(src.join("deleted"), b"CCCCDDDD").unwrap();
    let publish = [
        "store",
        "publish",
        "source",
        "repo",
        "--min-chunk",
        "4",
        "--max-chunk",
        "4",
    ];
    let a = json(cwd, &publish)["root"].as_str().unwrap().to_owned();
    // Insertion shifts positions; repeated old content remains reusable.
    fs::write(src.join("edited"), b"DDDDAAAABBBBAAAACCCCEEEE").unwrap();
    fs::set_permissions(src.join("metadata"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::remove_file(src.join("deleted")).unwrap();
    fs::write(src.join("added"), b"AAAAFFFF").unwrap();
    fs::write(src.join("empty"), b"").unwrap();
    let b = json(cwd, &publish)["root"].as_str().unwrap().to_owned();
    let store = mersync_store::Store::open(cwd.join("repo")).unwrap();
    mersync_testkit::overwrite(&store, mersync_core::data_id(b"AAAA"), b"xxxx");
    let normal = json(cwd, &["diff", "repo", &a, &b]);
    assert!(normal.get("chunk_summary").is_none());
    assert!(
        normal["changes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c.get("chunks").is_none())
    );
    let verbose = json(cwd, &["diff", "repo", &a, &b, "--verbose"]);
    assert_eq!(
        verbose["chunk_summary"],
        serde_json::json!({
            "old_total": 7, "total": 10, "different": 4, "reused": 6, "old_bytes": 28, "total_bytes": 40, "different_bytes": 16, "reused_bytes": 24
        })
    );
    let rows = verbose["changes"].as_array().unwrap();
    let chunks = |name| rows.iter().find(|c| c["path"] == name).unwrap()["chunks"].clone();
    assert_eq!(
        chunks("edited"),
        serde_json::json!({"old_total":3,"total":6,"different":2,"reused":4, "old_bytes": 12, "total_bytes": 24, "different_bytes": 8, "reused_bytes": 16})
    );
    assert_eq!(
        chunks("metadata"),
        serde_json::json!({"old_total":2,"total":2,"different":0,"reused":2, "old_bytes": 8, "total_bytes": 8, "different_bytes": 0, "reused_bytes": 8})
    );
    assert_eq!(
        chunks("added"),
        serde_json::json!({"old_total":0,"total":2,"different":2,"reused":0, "old_bytes": 0, "total_bytes": 8, "different_bytes": 8, "reused_bytes": 0})
    );
    assert_eq!(
        chunks("deleted"),
        serde_json::json!({"old_total":2,"total":0,"different":0,"reused":0, "old_bytes": 8, "total_bytes": 0, "different_bytes": 0, "reused_bytes": 0})
    );
    assert_eq!(
        chunks("empty"),
        serde_json::json!({"old_total":0,"total":0,"different":0,"reused":0, "old_bytes": 0, "total_bytes": 0, "different_bytes": 0, "reused_bytes": 0})
    );
    let text = mersync(cwd, &["diff", "repo", &a, &b, "-v"]);
    assert!(
        text.contains("~ edited  [chunks: 2/6 different, 4 reused (66.7%); total 3 -> 6]"),
        "{text}"
    );
    assert!(text.contains("- deleted  [chunks: 2 removed; total 2 -> 0]"));
    assert!(
        text.ends_with(
            "5 changes\nChunks (changed files): 4/10 different, 6 reused (60.0%); total 7 -> 10\nData (changed files): 16 B different, 24 B reused (60.0%); total 28 B -> 40 B\nEstimated content download: 16 B (excludes metadata and protocol overhead)\n"
        ),
        "{text}"
    );
    assert!(!text.contains("NaN"));
    assert!(mersync(cwd, &["--quiet", "diff", "repo", &a, &b, "-v"]).is_empty());
    assert_eq!(
        json(cwd, &["diff", "repo", &b, &b, "-v"])["changes"],
        serde_json::json!([])
    );
    assert_eq!(
        json(cwd, &["diff", "repo", &b, &b, "-v"])["chunk_summary"],
        serde_json::json!({"old_total": 0, "total": 0, "different": 0, "reused": 0, "old_bytes": 0, "total_bytes": 0, "different_bytes": 0, "reused_bytes": 0})
    );
    assert_eq!(
        mersync(cwd, &["diff", "repo", &b, &b, "-v"]),
        "0 changes\nChunks (changed files): 0/0 different, 0 reused; total 0 -> 0\nData (changed files): 0 B different, 0 B reused; total 0 B -> 0 B\nEstimated content download: 0 B (excludes metadata and protocol overhead)\n"
    );
}

#[test]
fn store_tag_accepts_a_positional_version() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"first").unwrap();
    let old = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    fs::write(cwd.join("source/file"), b"second").unwrap();
    let latest = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    for (name, version) in [("release-1", old.as_str()), ("alias", "release-1")] {
        assert_eq!(
            json(cwd, &["store", "tag", "repo", name, version])["snapshot"],
            old
        );
    }
    assert_eq!(
        json(cwd, &["store", "tag", "repo", "current"])["snapshot"],
        latest
    );
    assert!(
        fails(
            cwd,
            &[
                "store",
                "tag",
                "repo",
                "ambiguous",
                &old,
                "--target",
                "latest"
            ]
        )
        .contains("cannot be used with")
    );
    fails(cwd, &["store", "tag", "repo", "invalid", "missing-version"]);
    let refs = json(cwd, &["store", "refs", "repo"]);
    assert_eq!(refs["refs"].as_array().unwrap().len(), 3);
    assert_eq!(json(cwd, &["store", "status", "repo"])["latest"], latest);
}

#[test]
fn verbose_diff_weights_transfer_by_chunk_lengths() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"AAAA").unwrap();
    let publish = [
        "store",
        "publish",
        "source",
        "repo",
        "--min-chunk",
        "4",
        "--max-chunk",
        "4",
    ];
    let a = json(cwd, &publish)["root"].as_str().unwrap().to_owned();
    fs::write(cwd.join("source/file"), b"AAAAZ").unwrap();
    let b = json(cwd, &publish)["root"].as_str().unwrap().to_owned();
    let report = json(cwd, &["diff", "repo", &a, &b, "-v"]);
    assert_eq!(
        report["chunk_summary"],
        serde_json::json!({
            "old_total": 1, "total": 2, "different": 1, "reused": 1,
            "old_bytes": 4, "total_bytes": 5, "different_bytes": 1, "reused_bytes": 4
        })
    );
    assert_eq!(report["changes"][0]["chunks"], report["chunk_summary"]);
    let text = mersync(cwd, &["diff", "repo", &a, &b, "-v"]);
    assert!(
        text.contains("Data (changed files): 1 B different, 4 B reused (80.0%); total 4 B -> 5 B"),
        "{text}"
    );
    assert!(text.contains("Estimated content download: 1 B"));
}

#[test]
fn reindex_repairs_lookup_without_changing_versions() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"hello").unwrap();
    let snapshot =
        json(cwd, &["store", "publish", "source", "repo", "--name", "v1"])["root"].clone();
    let refs = json(cwd, &["store", "refs", "repo"]);
    fs::remove_file(cwd.join("repo/v1/refs/lookup")).unwrap();
    let root = json(cwd, &["store", "reindex", "repo"])["lookup"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        cwd.join(format!("repo/v1/lookup/{}/{root}.lix", &root[..2]))
            .is_file()
    );
    assert_eq!(json(cwd, &["store", "status", "repo"])["latest"], snapshot);
    assert_eq!(json(cwd, &["store", "refs", "repo"]), refs);
    mersync(cwd, &["clone", &file_url(&cwd.join("repo")), "copy"]);
    assert_eq!(fs::read(cwd.join("copy/file")).unwrap(), b"hello");
}

#[test]
fn store_init_and_config_persist_defaults_and_publish_overrides() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    assert!(
        fails(
            cwd,
            &["store", "init", "invalid", "--max-pack-size", "1MiB"]
        )
        .contains("8 MiB")
    );
    assert!(!cwd.join("invalid").exists());
    let init = json(
        cwd,
        &[
            "store",
            "init",
            "repo",
            "--min-chunk",
            "4",
            "--max-chunk",
            "4",
            "--mask-bits",
            "10",
            "--max-pack-size",
            "8MiB",
            "--timestamps",
            "--max-depth",
            "2",
            "--verify-existing",
            "fast",
        ],
    );
    assert_eq!(init["config"]["max_pack_bytes"], 8 * 1024 * 1024);
    assert_eq!(init["config"]["verify_existing"], "fast");
    assert!(cwd.join("repo/private/.htaccess").exists());
    let status = json(cwd, &["store", "status", "repo"]);
    assert_eq!(status["objects"], 0);
    assert_eq!(status["latest"], serde_json::Value::Null);
    assert_eq!(status["config"], init["config"]);
    assert!(fails(cwd, &["store", "init", "repo"]).contains("already exists"));
    assert_eq!(
        json(cwd, &["store", "config", "repo"])["config"],
        init["config"]
    );
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"AAAABBBBCCCC").unwrap();
    let a = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(json(cwd, &["inspect", "repo", &a])["params"]["max"], 4);
    let b = json(
        cwd,
        &[
            "store",
            "publish",
            "source",
            "repo",
            "--max-chunk",
            "8",
            "--timestamps=false",
            "--no-max-depth",
            "--verify-existing",
            "full",
        ],
    )["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(json(cwd, &["inspect", "repo", &b])["params"]["max"], 8);
    assert_eq!(
        json(cwd, &["store", "config", "repo"])["config"],
        init["config"]
    );
    assert_eq!(
        json(cwd, &["store", "publish", "source", "repo"])["root"],
        a
    );
    let updated = json(
        cwd,
        &[
            "store",
            "config",
            "repo",
            "--max-chunk",
            "16",
            "--timestamps=false",
            "--no-max-depth",
            "--verify-existing",
            "full",
        ],
    );
    assert_eq!(updated["config"]["timestamps"], false);
    assert_eq!(updated["config"]["max_depth"], serde_json::Value::Null);
    let c = json(cwd, &["store", "publish", "source", "repo"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(json(cwd, &["inspect", "repo", &c])["params"]["max"], 16);
    fails(cwd, &["store", "config", "repo", "--min-chunk", "32"]);
    assert_eq!(
        json(cwd, &["store", "config", "repo"])["config"],
        updated["config"]
    );
    let mut unsupported = updated["config"].clone();
    unsupported["version"] = serde_json::json!(999);
    fs::write(
        cwd.join("repo/private/config.json"),
        serde_json::to_vec(&unsupported).unwrap(),
    )
    .unwrap();
    assert!(fails(cwd, &["store", "status", "repo"]).contains("unsupported store config version"));
}

#[test]
fn authentication_settings_store_references_and_can_be_replaced_or_cleared() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::write(cwd.join("password"), "private-password\n").unwrap();
    mersync(
        cwd,
        &[
            "init",
            "copy",
            "--url",
            "https://example.invalid/store",
            "--http-user",
            "reader",
            "--http-password-file",
            "password",
        ],
    );
    let path = cwd.join("copy/.mersync/config.json");
    let bytes = fs::read_to_string(&path).unwrap();
    assert!(!bytes.contains("private-password"));
    let config: serde_json::Value = serde_json::from_str(&bytes).unwrap();
    assert_eq!(config["auth"]["username"], "reader");
    assert_eq!(
        config["auth"]["password_file"],
        cwd.join("password").to_str().unwrap()
    );
    fs::write(cwd.join("token"), "private-token\n").unwrap();
    mersync(cwd, &["init", "copy", "--http-bearer-token-file", "token"]);
    let bytes = fs::read_to_string(&path).unwrap();
    assert!(!bytes.contains("private-token"));
    let config: serde_json::Value = serde_json::from_str(&bytes).unwrap();
    assert!(config["auth"]["username"].is_null());
    assert_eq!(
        config["auth"]["bearer_token_file"],
        cwd.join("token").to_str().unwrap()
    );
    fails(cwd, &["init", "copy", "--http-user", "reader"]);
    assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
    mersync(cwd, &["init", "copy", "--clear-auth"]);
    let config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(config.get("auth").is_none());
    mersync(cwd, &["init", "copy", "--http-bearer-token-file", "token"]);
    mersync(
        cwd,
        &["init", "copy", "--url", "https://different.invalid/store"],
    );
    let config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(
        config.get("auth").is_none(),
        "changing stores must not forward old credentials"
    );
}

#[test]
fn environment_credentials_are_loaded_on_access_and_redacted_from_trace() {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                request.push_str(&line);
            }
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("authorization: bearer rotated-private-token")
            );
            write!(
                stream,
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        }
    });
    let t = tempfile::tempdir().unwrap();
    let init = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .current_dir(t.path())
        .env("MERSYNC_TEST_AUTH_TOKEN", "initial-private-token")
        .args([
            "init",
            "copy",
            "--url",
            &url,
            "--allow-http",
            "--http-bearer-token-env",
            "MERSYNC_TEST_AUTH_TOKEN",
        ])
        .output()
        .unwrap();
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let config = fs::read_to_string(t.path().join("copy/.mersync/config.json")).unwrap();
    assert!(config.contains("MERSYNC_TEST_AUTH_TOKEN"));
    assert!(!config.contains("initial-private-token"));
    for args in [
        vec!["--debug=trace", "sync"],
        vec!["--debug=trace", "store", "versions"],
    ] {
        let sync = Command::new(env!("CARGO_BIN_EXE_mersync"))
            .current_dir(t.path().join("copy"))
            .env("MERSYNC_TEST_AUTH_TOKEN", "rotated-private-token")
            .args(args)
            .output()
            .unwrap();
        assert!(!sync.status.success());
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&sync.stdout),
            String::from_utf8_lossy(&sync.stderr)
        );
        assert!(log.contains("401"), "{log}");
        assert!(!log.contains("rotated-private-token"));
        assert!(!log.contains("initial-private-token"));
    }
    worker.join().unwrap();
}

#[test]
fn store_commands_discover_the_configured_local_store() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"data").unwrap();
    mersync(
        cwd,
        &["store", "init", "repo with spaces", "--mask-bits", "12"],
    );
    let url = file_url(&cwd.join("repo with spaces"));
    mersync(cwd, &["init", "work", "--url", &url]);
    let work = cwd.join("work");
    fs::create_dir(work.join("nested")).unwrap();
    assert_eq!(json(&work, &["store", "config"])["config"]["mask_bits"], 12);
    mersync(&work, &["store", "config", "--mask-bits", "13"]);
    let id = json(&work, &["store", "publish", "../source"])["root"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        json(&work.join("nested"), &["store", "status"])["latest"],
        id
    );
    assert_eq!(
        json(cwd, &["-C", "work/nested", "store", "config"])["config"]["mask_bits"],
        13
    );
    mersync(&work, &["store", "tag", "stable", "--target", &id]);
    assert_eq!(json(&work, &["store", "refs"])["refs"][0]["name"], "stable");
    mersync(&work, &["store", "untag", "stable", "--apply"]);
    mersync(&work, &["store", "retain", &id]);
    assert!(fails(&work, &["store", "forget", &id]).contains("latest"));
    mersync(&work, &["store", "versions"]);
    mersync(&work, &["store", "reindex"]);
    mersync(&work, &["store", "gc"]);
    mersync(cwd, &["store", "init", "other"]);
    assert!(json(&work, &["store", "status", "../other"])["latest"].is_null());
    assert!(fails(cwd, &["store", "status"]).contains("not inside a mersync directory"));
    mersync(cwd, &["init", "empty"]);
    assert!(fails(&cwd.join("empty"), &["store", "status"]).contains("no store configured"));
    mersync(
        cwd,
        &["init", "remote", "--url", "https://example.com/store"],
    );
    assert!(fails(&cwd.join("remote"), &["store", "status"]).contains("require a local store"));
    fs::write(work.join(".mersync/config.json"), b"invalid").unwrap();
    assert!(json(&work, &["store", "status", "../other"])["latest"].is_null());
    fails(&work, &["store", "status"]);
}

#[test]
fn diff_during_interrupted_sync_uses_snapshot_baseline() {
    let t = tempfile::tempdir().unwrap();
    let cwd = t.path();
    fs::create_dir(cwd.join("source")).unwrap();
    fs::write(cwd.join("source/file"), b"old").unwrap();
    let old = json(cwd, &["store", "publish", "source", "repo"])["root"].clone();
    mersync(cwd, &["clone", &file_url(&cwd.join("repo")), "installed"]);
    fs::write(cwd.join("source/file"), b"new").unwrap();
    let target = json(cwd, &["store", "publish", "source", "repo"])["root"].clone();
    let output = cwd.join("installed");
    let state = output.join(STATE_DIR);
    let root = fs::read(state.join("root")).unwrap();
    let clean = json(&output, &["diff", "-v"]);
    fs::create_dir(state.join(".staging-test")).unwrap();
    fs::write(state.join(".staging-test/partial"), b"downloaded").unwrap();
    for phase in ["Preparing", "Installing"] {
        let journal = serde_json::to_vec(&serde_json::json!({
            "target": target, "previous": old,
            "phase": phase, "staging": ".staging-test"
        }))
        .unwrap();
        fs::write(state.join("journal.json"), &journal).unwrap();
        if phase == "Installing" {
            // Recovery may temporarily remove the root marker; the journal
            // still records the predecessor. Visible files are not the baseline.
            fs::remove_file(state.join("root")).unwrap();
            fs::write(output.join("file"), b"partially installed").unwrap();
        }
        let preview = json(&output, &["diff", "-v"]);
        assert_eq!(preview["from"], old);
        assert_eq!(preview["to"], target);
        assert_eq!(preview["changes"], clean["changes"]);
        assert_eq!(preview["chunk_summary"], clean["chunk_summary"]);
        assert_eq!(preview["pending_sync"]["target"], target);
        assert_eq!(preview["pending_sync"]["phase"], phase.to_lowercase());
        let text = mersync(&output, &["diff"]);
        assert!(text.contains(&format!("Snapshot baseline: {}", old.as_str().unwrap())));
        assert!(text.contains("Comparing snapshots"));
        assert_eq!(mersync(&output, &["--quiet", "diff"]), "");
        assert_eq!(fs::read(state.join("journal.json")).unwrap(), journal);
        assert_eq!(
            fs::read(state.join(".staging-test/partial")).unwrap(),
            b"downloaded"
        );
        if phase == "Preparing" {
            assert_eq!(fs::read(state.join("root")).unwrap(), root);
            assert_eq!(fs::read(output.join("file")).unwrap(), b"old");
        } else {
            assert!(!state.join("root").exists());
            assert_eq!(
                fs::read(output.join("file")).unwrap(),
                b"partially installed"
            );
        }
    }
}
