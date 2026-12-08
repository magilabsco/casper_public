//! End to end through a real Leviathan: index a small dataset, build the
//! digest, send the agent's recall search through `casper-shim ... mcp`, and
//! check the hint and the run record. Skipped without a `leviathan` binary
//! (set CASPER_TEST_LEVIATHAN, or have it on PATH).

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::{Value, json};

fn leviathan() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("CASPER_TEST_LEVIATHAN") {
        return Some(PathBuf::from(p));
    }
    let out = Command::new("which").arg("leviathan").output().ok()?;
    let path = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!path.is_empty()).then(|| PathBuf::from(path))
}

#[test]
fn the_recall_search_comes_back_with_a_hint_and_a_run_record() {
    let Some(lev) = leviathan() else {
        eprintln!("skipped: no leviathan binary");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("jobs.jsonl");
    let mut rows = String::new();
    for i in 0..60 {
        let site = ["north", "south", "east"][i % 3];
        let kind = ["repair", "service"][i % 2];
        rows.push_str(
            &json!({"id": format!("J{i}"), "site": site, "site_name": format!("{site} plant"), "kind": kind,
            "opened": format!("202{}-0{}-1{}", 3 + i % 2, 1 + i % 9, i % 9), "hours": (i % 7) as f64 + 0.5,
            "summary": format!("job {i} on the line")})
            .to_string(),
        );
        rows.push('\n');
    }
    std::fs::write(&data, rows).unwrap();
    let index = dir.path().join("jobs.db");
    let ok = Command::new(&lev)
        .args([
            "--index",
            index.to_str().unwrap(),
            "index",
            "-q",
            data.to_str().unwrap(),
            "--id",
            "id",
            "--group",
            "site",
        ])
        .args(["--group-name", "site_name", "--date", "opened", "--filter", "kind"])
        .status()
        .unwrap();
    assert!(ok.success());
    let state = dir.path().join("state");
    let casper = env!("CARGO_BIN_EXE_casper");
    let out = Command::new(casper)
        .args(["digest", "--state", state.to_str().unwrap(), "--index", index.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    let mut child = Command::new(env!("CARGO_BIN_EXE_casper-shim"))
        .args(["--index", index.to_str().unwrap(), "mcp"])
        .env("CASPER_LEVIATHAN", &lev)
        .env("CASPER_STATE", &state)
        .env("CASPER_MODE", "force:answer")
        .env("CASPER_RUN_ID", "t1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut call = |msg: Value| -> Value {
        writeln!(stdin, "{msg}").unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        out.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let init = call(json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}));
    assert!(init["result"].is_object(), "{init}");
    let reply = call(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "search",
        "arguments": {"query": "How many repair jobs did north plant have in 2023?", "limit": 5, "origin": "recall", "format": "json"}}}));
    let payload: Value = serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let hint = payload["hint"].as_str().unwrap_or_default();
    assert!(hint.contains("north plant (north)") && hint.contains("kind = repair"), "{hint}");
    // An ordinary search passes through untouched.
    let plain = call(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "search",
        "arguments": {"query": "job", "format": "json"}}}));
    let payload: Value = serde_json::from_str(plain["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(payload.get("hint").is_none());
    drop(stdin);
    child.wait().unwrap();
    let record: Value = serde_json::from_str(&std::fs::read_to_string(state.join("runs/t1.json")).unwrap()).unwrap();
    assert_eq!(record["decisions"][0]["arm"], "answer");
    let origins: Vec<&str> =
        record["tool_calls"].as_array().unwrap().iter().filter_map(|c| c["origin"].as_str()).collect();
    assert_eq!(origins, ["recall", "agent"]);
}
