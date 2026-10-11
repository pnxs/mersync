use std::{fs, process::Command};
fn run(args: &[&str]) -> serde_json::Value {
    let out = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .arg("--json")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}
#[test]
fn publish_diff_inspect_gc_and_help() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let store = t.path().join("repo");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("file"), b"a").unwrap();
    let src = src.to_str().unwrap();
    let store = store.to_str().unwrap();
    let a = run(&["publish", "--source", src, "--store", store]);
    fs::write(std::path::Path::new(src).join("file"), b"b").unwrap();
    let b = run(&["publish", "--source", src, "--store", store]);
    let a = a["root"].as_str().unwrap();
    let b = b["root"].as_str().unwrap();
    let diff = run(&["diff", "--store", store, a, b]);
    assert_eq!(diff["changes"][0]["operation"], "UPDATE");
    assert_eq!(run(&["inspect", "--store", store, b])["type"], "snapshot");
    assert_eq!(run(&["gc", "--store", store, "--dry-run"])["dry_run"], true);
    let help = Command::new(env!("CARGO_BIN_EXE_mersync"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("inspect"));
}

#[test]
fn file_url_preserves_hardlinks_without_linking_identical_independent_files() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let repo = t.path().join("repo");
    let output = t.path().join("output");
    fs::create_dir_all(src.join("nested")).unwrap();
    fs::write(src.join("original"), vec![7; 1024 * 1024]).unwrap();
    fs::hard_link(src.join("original"), src.join("nested/alias")).unwrap();
    fs::copy(src.join("original"), src.join("independent")).unwrap();
    let published = run(&[
        "publish",
        "--source",
        src.to_str().unwrap(),
        "--store",
        repo.to_str().unwrap(),
    ]);
    let root = published["root"].as_str().unwrap();
    let inspected = run(&["inspect", "--store", repo.to_str().unwrap(), root]);
    assert_eq!(inspected["hardlinks"], true);
    let url = format!("file://{}", repo.to_str().unwrap());
    let result = run(&["sync", "--url", &url, "--output", output.to_str().unwrap()]);
    assert_eq!(result["result"]["bytes_written"], 2 * 1024 * 1024);
    let original = fs::metadata(output.join("original")).unwrap();
    let alias = fs::metadata(output.join("nested/alias")).unwrap();
    let independent = fs::metadata(output.join("independent")).unwrap();
    assert_eq!(original.ino(), alias.ino());
    assert_ne!(original.ino(), independent.ino());
    assert_eq!(original.nlink(), 2);
    run(&["verify", "--output", output.to_str().unwrap()]);
}

#[test]
fn file_url_sync_update_rollback_and_incremental_export() {
    use std::os::unix::fs::MetadataExt;
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let repo = t.path().join("repo with spaces");
    let output = t.path().join("installed");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("hello"), b"old").unwrap();
    fs::write(src.join("removed"), b"removed").unwrap();
    fs::write(src.join("stable"), b"unchanged").unwrap();
    let mut seed = 123u64;
    let mut big: Vec<u8> = (0..2 * 1024 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    fs::write(src.join("big"), &big).unwrap();
    let publish = || {
        run(&[
            "publish",
            "--source",
            src.to_str().unwrap(),
            "--store",
            repo.to_str().unwrap(),
        ])
    };
    let first = publish();
    let from = first["root"].as_str().unwrap();
    run(&["init", output.to_str().unwrap()]);
    let url = format!("file://{}", repo.to_str().unwrap().replace(' ', "%20"));
    let sync = |target: &str| {
        run(&[
            "sync",
            "--url",
            &url,
            "--target",
            target,
            "--output",
            output.to_str().unwrap(),
        ])
    };
    let first_sync = sync("latest");
    assert_eq!(first_sync["http"]["requests"], 0);
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"old");
    let stable_inode = fs::metadata(output.join("stable")).unwrap().ino();
    fs::write(src.join("hello"), b"new").unwrap();
    fs::remove_file(src.join("removed")).unwrap();
    big.insert(1024, 17);
    fs::write(src.join("big"), &big).unwrap();
    let second = publish();
    let to = second["root"].as_str().unwrap();
    let update = sync("latest");
    assert!(update["http"]["chunk_bytes"].as_u64().unwrap() < big.len() as u64 / 2);
    assert_eq!(fs::read(output.join("big")).unwrap(), big);
    assert_eq!(
        fs::metadata(output.join("stable")).unwrap().ino(),
        stable_inode
    );
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"new");
    assert!(!output.join("removed").exists());
    run(&["verify", "--output", output.to_str().unwrap()]);
    assert_eq!(sync(to)["result"]["unchanged"], true);
    sync(from);
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"old");
    let cache = mersync_store::Store::metadata(output.join(".mersync")).unwrap();
    let mut metadata_bytes = 0u64;
    for (id, bytes) in cache.metadata_objects().unwrap() {
        cache.object(id).unwrap(); // Only metadata is persisted.
        metadata_bytes += bytes;
    }
    assert!(!output.join(".mersync/cache").exists());
    assert!(output.join(".mersync/metadata.db").is_file());
    // The open connection above keeps SQLite's WAL companions next to the database.
    let state_names: std::collections::BTreeSet<_> = fs::read_dir(output.join(".mersync"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| !n.ends_with("-wal") && !n.ends_with("-shm"))
        .collect();
    assert_eq!(
        state_names,
        [
            "metadata.db",
            "metadata.lock",
            "root",
            "output.json",
            "lock"
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    );
    assert!(metadata_bytes < big.len() as u64 / 100);
    for entry in fs::read_dir(&output).unwrap() {
        let name = entry.unwrap().file_name();
        assert!(
            [".mersync", "hello", "removed", "stable", "big"]
                .iter()
                .any(|expected| name == *expected)
        );
    }
    assert!(!output.join(".mersync").read_dir().unwrap().any(|e| {
        let name = e.unwrap().file_name();
        let name = name.to_string_lossy();
        name.starts_with(".staging-") || name.starts_with(".backup-")
    }));
    let package = t.path().join("package");
    let changes = package.join("changes.json");
    run(&[
        "sync",
        "--url",
        &url,
        "--mode",
        "incremental",
        "--from",
        from,
        "--target",
        to,
        "--state",
        output.join(".mersync").to_str().unwrap(),
        "--output",
        package.to_str().unwrap(),
        "--changes",
        changes.to_str().unwrap(),
    ]);
    assert_eq!(fs::read(package.join("files/hello")).unwrap(), b"new");
    let report: serde_json::Value = serde_json::from_slice(&fs::read(changes).unwrap()).unwrap();
    assert!(
        report["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["operation"] == "DELETE" && c["path"] == "removed")
    );
}

#[test]
fn migrates_legacy_generations_and_removes_cached_content() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let repo = t.path().join("repo");
    let output = t.path().join("installed");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("data"), vec![7; 1024 * 1024]).unwrap();
    // The simulated legacy client cache mirrors the v1 per-object layout.
    let published = run(&[
        "publish",
        "--format",
        "v1",
        "--source",
        src.to_str().unwrap(),
        "--store",
        repo.to_str().unwrap(),
    ]);
    let root = published["root"].as_str().unwrap();
    run(&["init", output.to_str().unwrap()]);
    let generation = output.join("generations").join(root);
    fs::create_dir_all(&generation).unwrap();
    fs::copy(src.join("data"), generation.join("data")).unwrap();
    std::os::unix::fs::symlink(format!("generations/{root}"), output.join("active")).unwrap();
    fs::write(output.join("lock"), b"").unwrap();
    let cache = mersync_store::Store::new(output.join(".mersync/cache")).unwrap();
    // Simulate the old client, which persisted raw chunks alongside metadata.
    for prefix in fs::read_dir(repo.join("v1/objects")).unwrap() {
        let prefix = prefix.unwrap();
        fs::create_dir_all(cache.root.join("v1/objects").join(prefix.file_name())).unwrap();
        for e in fs::read_dir(prefix.path()).unwrap() {
            let e = e.unwrap();
            fs::copy(
                e.path(),
                cache
                    .root
                    .join("v1/objects")
                    .join(prefix.file_name())
                    .join(e.file_name()),
            )
            .unwrap();
        }
    }
    cache.retain(root.parse().unwrap(), true).unwrap();
    let url = format!("file://{}", repo.to_str().unwrap());
    let result = run(&["sync", "--url", &url, "--output", output.to_str().unwrap()]);
    assert_eq!(result["http"]["chunk_bytes"], 0);
    assert_eq!(fs::read(output.join("data")).unwrap(), vec![7; 1024 * 1024]);
    let names: std::collections::BTreeSet<_> = fs::read_dir(&output)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(
        names,
        [
            std::ffi::OsString::from(".mersync"),
            std::ffi::OsString::from("data")
        ]
        .into_iter()
        .collect()
    );
    assert!(!cache.root.exists());
    let cache = mersync_store::Store::metadata(output.join(".mersync")).unwrap();
    for (id, _) in cache.metadata_objects().unwrap() {
        cache.object(id).unwrap();
    }
    run(&["verify", "--output", output.to_str().unwrap()]);
    run(&["gc", "--store", cache.root.to_str().unwrap(), "--apply"]);
}

#[test]
fn sync_with_local_state_and_discover_from_subdirectory() {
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
    let src = t.path().join("source");
    let repo = t.path().join("repo");
    let output = t.path().join("installed");
    fs::create_dir(&src).unwrap();
    fs::create_dir(&output).unwrap();
    fs::write(src.join("hello"), b"hello").unwrap();
    fs::create_dir(src.join("sub")).unwrap();
    let snapshot = run(&[
        "publish",
        "--source",
        src.to_str().unwrap(),
        "--store",
        repo.to_str().unwrap(),
    ]);
    let root = snapshot["root"].as_str().unwrap();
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
    let invoke = |cwd: &std::path::Path, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mersync"))
            .current_dir(cwd)
            .arg("--json")
            .args(args)
            .output()
            .unwrap()
    };
    let init = invoke(t.path(), &["init", output.to_str().unwrap()]);
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let init_again = invoke(&output, &["init"]);
    assert!(init_again.status.success());
    let empty_status = invoke(&output, &["status"]);
    assert!(empty_status.status.success());
    let empty_status: serde_json::Value = serde_json::from_slice(&empty_status.stdout).unwrap();
    assert!(empty_status["active"].is_null());
    let args = ["sync", "--url", &url, "--allow-http", "--target", "latest"];
    let first = invoke(&output, &args);
    let second = invoke(&output.join("sub"), &args);
    stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&second.stdout).unwrap();
    assert_eq!(result["result"]["unchanged"], true);
    assert!(output.join(".mersync/metadata.db").is_file());
    assert!(!output.join(".mersync/cache").exists());
    assert!(output.join(".mersync/output.json").is_file());
    assert!(!output.join(".mersync/journal.json").exists());
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"hello");
    let status = invoke(&output.join("sub"), &["status"]);
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["active"], root);
    assert_eq!(status["pending"], false);
    let reinit = invoke(&output, &["init"]);
    assert!(reinit.status.success());
    assert_eq!(fs::read(output.join("hello")).unwrap(), b"hello");
    let verify = invoke(t.path(), &["verify", "--output", output.to_str().unwrap()]);
    assert!(
        verify.status.success(),
        "{}",
        String::from_utf8_lossy(&verify.stderr)
    );
    let nested = output.join("nested");
    let init_nested = invoke(&output, &["init", "nested"]);
    assert!(init_nested.status.success());
    fs::create_dir(nested.join("child")).unwrap();
    let nested_status = invoke(&nested.join("child"), &["status"]);
    assert!(nested_status.status.success());
    let nested_status: serde_json::Value = serde_json::from_slice(&nested_status.stdout).unwrap();
    assert!(nested_status["active"].is_null());
    assert_eq!(nested_status["output"], nested.to_str().unwrap());
    let missing = invoke(&src, &["status"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no .mersync directory found"));
}
