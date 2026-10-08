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
