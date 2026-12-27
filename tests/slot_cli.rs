#![cfg(feature = "cli")]

use std::process::{Command, Output};

use serde_json::Value;
use tempfile::TempDir;

fn cais() -> Command {
    Command::new(env!("CARGO_BIN_EXE_cais"))
}

fn run(state_dir: &std::path::Path, args: &[&str]) -> Output {
    cais()
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .expect("run cais")
}

fn stdout_str(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).to_string()
}

fn stderr_str(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

#[test]
fn version_flag_prints_package_version() {
    let out = cais().arg("--version").output().expect("run cais");
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        stdout_str(&out).trim(),
        format!("cais {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn list_empty_state_dir_prints_no_active_slots() {
    let dir = TempDir::new().expect("tempdir");

    let human = run(dir.path(), &["slot", "list"]);
    assert_eq!(human.status.code(), Some(0));
    assert_eq!(stdout_str(&human).trim(), "no active slots");

    let json = run(dir.path(), &["slot", "list", "--json"]);
    assert_eq!(json.status.code(), Some(0));
    let val: Value = serde_json::from_str(&stdout_str(&json)).expect("valid json");
    assert_eq!(val, serde_json::json!([]));
}

#[test]
fn take_list_and_release_by_id_round_trip() {
    let dir = TempDir::new().expect("tempdir");
    let pid = std::process::id().to_string();

    let take = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
            "--pid",
            &pid,
            "--capacity",
            "10",
            "--protected-reserve",
            "0",
            "--max-age-secs",
            "60",
            "--unmetered",
        ],
    );
    assert_eq!(take.status.code(), Some(0), "stderr: {}", stderr_str(&take));
    let take_out = stdout_str(&take);
    let parts: Vec<&str> = take_out.split_whitespace().collect();
    assert!(parts.len() >= 2 && parts[0] == "granted", "out: {take_out}");
    let id = parts[1];
    assert_eq!(
        take_out.trim(),
        format!("granted {id} on test-pool (1 units, holder test-holder, pid {pid})")
    );

    let list_json = run(dir.path(), &["slot", "list", "--json"]);
    assert_eq!(list_json.status.code(), Some(0));
    let arr: Vec<Value> = serde_json::from_str(&stdout_str(&list_json)).expect("valid json");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["pool"], "test-pool");
    assert_eq!(arr[0]["units"], 1.0);
    assert_eq!(arr[0]["holder"], "test-holder");
    assert_eq!(arr[0]["pid"], std::process::id());
    assert!(arr[0]["acquired_at"].is_u64());

    let list_human = run(dir.path(), &["slot", "list"]);
    assert_eq!(list_human.status.code(), Some(0));
    let list_human_out = stdout_str(&list_human);
    let lines: Vec<&str> = list_human_out.lines().collect();
    assert_eq!(lines.len(), 2, "out: {list_human_out}");
    assert!(
        lines[0].contains("pool")
            && lines[0].contains("units")
            && lines[0].contains("holder")
            && lines[0].contains("pid")
    );
    assert!(
        lines[1].contains("test-pool")
            && lines[1].contains("test-holder")
            && lines[1].contains(&pid)
    );

    let list_other = run(dir.path(), &["slot", "list", "--pool", "other-pool"]);
    assert_eq!(list_other.status.code(), Some(0));
    assert_eq!(stdout_str(&list_other).trim(), "no active slots");

    let rel1 = run(dir.path(), &["slot", "release", "--id", id]);
    assert_eq!(rel1.status.code(), Some(0));
    assert_eq!(stdout_str(&rel1).trim(), "released");

    let rel2 = run(dir.path(), &["slot", "release", "--id", id]);
    assert_eq!(rel2.status.code(), Some(0));
    assert_eq!(stdout_str(&rel2).trim(), "not found");
}

#[test]
fn take_without_declared_flags_exits_2() {
    let dir = TempDir::new().expect("tempdir");

    let none = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
        ],
    );
    assert_eq!(none.status.code(), Some(2));
    assert!(stderr_str(&none).contains("requires declared pool values"));

    let no_unmetered = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
            "--capacity",
            "10",
            "--protected-reserve",
            "0",
            "--max-age-secs",
            "60",
        ],
    );
    assert_eq!(no_unmetered.status.code(), Some(2));
    assert!(stderr_str(&no_unmetered).contains("--unmetered"));

    let no_capacity = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
            "--protected-reserve",
            "0",
            "--max-age-secs",
            "60",
            "--unmetered",
        ],
    );
    assert_eq!(no_capacity.status.code(), Some(2));
    assert!(stderr_str(&no_capacity).contains("--capacity"));
}

#[test]
fn take_refusal_human_and_json_exit_1() {
    let dir = TempDir::new().expect("tempdir");
    let pid = std::process::id().to_string();

    let human = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "6",
            "--holder",
            "test-holder",
            "--pid",
            &pid,
            "--capacity",
            "10",
            "--protected-reserve",
            "5",
            "--max-age-secs",
            "60",
            "--unmetered",
        ],
    );
    assert_eq!(human.status.code(), Some(1));
    assert!(
        stderr_str(&human).starts_with("cais: refused slot on test-pool:"),
        "stderr: {}",
        stderr_str(&human)
    );

    let json = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "6",
            "--holder",
            "test-holder",
            "--pid",
            &pid,
            "--capacity",
            "10",
            "--protected-reserve",
            "5",
            "--max-age-secs",
            "60",
            "--unmetered",
            "--json",
        ],
    );
    assert_eq!(json.status.code(), Some(1));
    let val: Value = serde_json::from_str(&stdout_str(&json)).expect("valid json");
    assert_eq!(val["granted"], false);
    assert!(val["reason"].as_str().is_some());

    let metered = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
            "--pid",
            &pid,
            "--capacity",
            "10",
            "--protected-reserve",
            "0",
            "--max-age-secs",
            "60",
            "--unmetered=false",
        ],
    );
    assert_eq!(metered.status.code(), Some(1));
    assert!(
        stderr_str(&metered).contains("capacity unknown"),
        "stderr: {}",
        stderr_str(&metered)
    );
}

#[test]
fn release_by_holder_and_missing_args() {
    let dir = TempDir::new().expect("tempdir");

    let empty = run(dir.path(), &["slot", "release"]);
    assert_eq!(empty.status.code(), Some(2));
    assert!(stderr_str(&empty).contains("provide either --id ID or both --pool P and --holder H"));

    let partial = run(dir.path(), &["slot", "release", "--pool", "test-pool"]);
    assert_eq!(partial.status.code(), Some(2));
    assert!(
        stderr_str(&partial).contains("provide either --id ID or both --pool P and --holder H")
    );

    let mut holder_proc = Command::new("sleep")
        .arg("60")
        .spawn()
        .expect("spawn sleep holder");
    let pid = holder_proc.id().to_string();

    let take = run(
        dir.path(),
        &[
            "slot",
            "take",
            "--pool",
            "test-pool",
            "--units",
            "1",
            "--holder",
            "test-holder",
            "--pid",
            &pid,
            "--capacity",
            "10",
            "--protected-reserve",
            "0",
            "--max-age-secs",
            "60",
            "--unmetered",
            "--json",
        ],
    );
    assert_eq!(take.status.code(), Some(0), "stderr: {}", stderr_str(&take));
    let res: Value = serde_json::from_str(&stdout_str(&take)).expect("valid json");
    let id = res["id"].as_str().expect("id string");
    assert_eq!(res["pool"], "test-pool");
    assert_eq!(res["holder"], "test-holder");

    // Releasing a live holder by (pool, holder) is refused by the ledger.
    let live_rel = run(
        dir.path(),
        &[
            "slot",
            "release",
            "--pool",
            "test-pool",
            "--holder",
            "test-holder",
            "--json",
        ],
    );
    assert_eq!(live_rel.status.code(), Some(2));
    assert!(stderr_str(&live_rel).contains("refused to release live reservation"));

    // Once the holder process exits, release by (pool, holder) reaps it.
    let _ = holder_proc.kill();
    let _ = holder_proc.wait();

    let rel = run(
        dir.path(),
        &[
            "slot",
            "release",
            "--pool",
            "test-pool",
            "--holder",
            "test-holder",
            "--json",
        ],
    );
    assert_eq!(rel.status.code(), Some(0), "stderr: {}", stderr_str(&rel));
    let rel_val: Value = serde_json::from_str(&stdout_str(&rel)).expect("valid json");
    assert_eq!(
        rel_val,
        serde_json::json!({
            "pool": "test-pool",
            "holder": "test-holder",
            "released": [id],
        })
    );
}
