//! The MCP proxy: Melchior <-> Casper <-> `leviathan mcp`.
//!
//! Every line passes through unchanged, timed. The one exception is the
//! search the agent makes for each new message (`"origin": "recall"`):
//! Casper decides on a hint for that message and adds it to the search result
//! as `hint`. Casper's own calls to Leviathan use ids starting `casper-`, and
//! their replies never reach the agent.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::digest::Digest;
use crate::rng::Rng;
use crate::state::{RunRecord, State, ToolCall};
use crate::{Mode, context, decide, v2};

/// The `digest` tool Casper adds to Leviathan's (v2, `CASPER_TOOL=1`).
const TOOL_NAME: &str = "digest";

fn tool_spec() -> Value {
    json!({
        "name": TOOL_NAME,
        "description": "Exact answers precomputed over every record of this index at index time: counts, totals, \
    averages, latest records, top groups, and distinct counts, by group, filter value, group attribute, year or day. Ask \
    the question in plain words (name the group, values and year as the question does). Answers in about a millisecond; \
    when it says the question is not covered, use aggregate or search instead. Use it first for how many, how much, which \
    has the most, latest and how many different.",
        "inputSchema": {"type": "object", "properties": {"question": {"type": "string", "description": "The question, in plain words"}}, "required": ["question"]}
    })
}

fn tool_on() -> bool {
    v2() && std::env::var("CASPER_TOOL").is_ok_and(|v| v == "1")
}

/// The `digest` tool's answer to `question`.
fn tool_answer(question: &str, d: &Digest) -> String {
    let ctx = context(question, d);
    match (ctx.exact, ctx.answer) {
        (Some(e), _) => format!("{}\nAnswer: {}", e.text, e.value),
        (None, Some(facts)) => format!(
            "Not an exact answer to the whole question; related facts:\n{facts}\nCheck the rest with aggregate."
        ),
        (None, None) => "The digest does not cover this question; use aggregate or search.".to_string(),
    }
}

struct Shared {
    /// None once the agent has hung up (closing Leviathan's input ends it).
    child_in: Mutex<Option<ChildStdin>>,
    /// Replies Casper is waiting for, by request id.
    waiting: Mutex<HashMap<String, Sender<Value>>>,
    /// Agent requests in flight: id -> (tool, origin, started).
    inflight: Mutex<HashMap<String, (String, String, Instant)>>,
    calls: Mutex<Vec<ToolCall>>,
    /// Agent `tools/list` requests in flight (their replies get Casper's tool).
    list_ids: Mutex<HashSet<String>>,
    next_id: AtomicU64,
    /// Saved after every decision and tool call: the agent may kill this
    /// process instead of closing its input.
    record: Mutex<RunRecord>,
    state: Option<State>,
}

fn id_key(v: &Value) -> String {
    match v {
        Value::String(s) => format!("s:{s}"),
        other => format!("v:{other}"),
    }
}

impl Shared {
    fn persist(&self) {
        let Some(state) = &self.state else { return };
        let mut record = self.record.lock().unwrap();
        record.tool_calls = self.calls.lock().unwrap().clone();
        record.leviathan_ms = record.tool_calls.iter().filter(|c| c.origin != "casper").map(|c| c.ms).sum();
        if let Err(e) = state.save_run(&record) {
            eprintln!("casper: cannot save run record: {e}");
        }
    }

    fn send(&self, line: &str) {
        if let Some(w) = self.child_in.lock().unwrap().as_mut() {
            let _ = writeln!(w, "{line}");
            let _ = w.flush();
        }
    }

    /// Call a Leviathan tool for Casper itself; its JSON payload, if any.
    fn probe(&self, tool: &str, args: Value) -> Option<Value> {
        let id = format!("casper-{}", self.next_id.fetch_add(1, Ordering::SeqCst));
        let (tx, rx) = channel();
        self.waiting.lock().unwrap().insert(id_key(&Value::String(id.clone())), tx);
        self.send(
            &json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": tool, "arguments": args}})
                .to_string(),
        );
        let reply = rx.recv_timeout(Duration::from_secs(20)).ok()?;
        let text = reply["result"]["content"][0]["text"].as_str()?;
        serde_json::from_str(text).ok()
    }
}

fn spawn(leviathan: &str, args: &[String]) -> std::io::Result<Child> {
    Command::new(leviathan).args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn()
}

/// The question in a recall search.
fn recall_question(request: &Value) -> Option<String> {
    let params = &request["params"];
    let args = &params["arguments"];
    // The agent may send the whole message besides the (shortened) query.
    (request["method"] == "tools/call" && params["name"] == "search" && args["origin"] == "recall")
        .then(|| args["message"].as_str().or(args["query"].as_str()).map(str::to_string))
        .flatten()
}

/// Add `hint` to a search reply (its JSON text payload).
fn with_hint(mut reply: Value, hint: &str) -> Value {
    if let Some(text) = reply["result"]["content"][0]["text"].as_str()
        && let Ok(mut payload) = serde_json::from_str::<Value>(text)
        && payload.is_object()
    {
        payload["hint"] = Value::String(hint.to_string());
        reply["result"]["content"][0]["text"] = Value::String(payload.to_string());
    }
    reply
}

/// Run as `leviathan ... mcp` would, between the agent (our stdin/stdout)
/// and the real Leviathan. Returns the child's exit code.
pub fn run(leviathan: &str, args: &[String], state: Option<State>, mode: Mode) -> i32 {
    let mut child = match spawn(leviathan, args) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("casper: cannot start {leviathan}: {e}");
            return 1;
        }
    };
    let child_out = child.stdout.take().expect("piped stdout");
    let record = RunRecord {
        run_id: std::env::var("CASPER_RUN_ID").unwrap_or_else(|_| format!("run-{}", std::process::id())),
        mode: format!("{mode:?}"),
        index: args.windows(2).find(|w| w[0] == "--index").map(|w| w[1].clone()).unwrap_or_default(),
        ..Default::default()
    };
    let shared = Arc::new(Shared {
        child_in: Mutex::new(child.stdin.take()),
        waiting: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        calls: Mutex::new(Vec::new()),
        list_ids: Mutex::new(HashSet::new()),
        next_id: AtomicU64::new(1),
        record: Mutex::new(record),
        state,
    });
    let stdout = Arc::new(Mutex::new(std::io::stdout()));

    // Leviathan -> agent (or -> Casper, for Casper's own calls).
    let reader = {
        let shared = shared.clone();
        let stdout = stdout.clone();
        std::thread::spawn(move || {
            for mut line in BufReader::new(child_out).lines().map_while(Result::ok) {
                let mut parsed: Option<Value> = serde_json::from_str(&line).ok();
                if let Some(v) = parsed.as_mut()
                    && !v["id"].is_null()
                    && shared.list_ids.lock().unwrap().remove(&id_key(&v["id"]))
                    && let Some(tools) = v["result"]["tools"].as_array_mut()
                {
                    tools.push(tool_spec());
                    line = v.to_string();
                }
                if let Some(v) = &parsed
                    && !v["id"].is_null()
                {
                    let key = id_key(&v["id"]);
                    if let Some(tx) = shared.waiting.lock().unwrap().remove(&key) {
                        let _ = tx.send(v.clone());
                        continue;
                    }
                    if let Some((tool, origin, started)) = shared.inflight.lock().unwrap().remove(&key) {
                        shared.calls.lock().unwrap().push(ToolCall {
                            tool,
                            origin,
                            ms: started.elapsed().as_secs_f64() * 1000.0,
                            bytes: line.len() as u64,
                        });
                        shared.persist();
                    }
                }
                let mut out = stdout.lock().unwrap();
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            }
        })
    };

    // Load what Casper knows only once a recall needs it.
    let mut digest: Option<Option<Digest>> = None;
    let mut rng = Rng::from_entropy();

    // Agent -> Leviathan.
    for line in std::io::stdin().lock().lines().map_while(Result::ok) {
        let Ok(request) = serde_json::from_str::<Value>(&line) else {
            shared.send(&line);
            continue;
        };
        let has_id = !request["id"].is_null();
        if tool_on() && has_id && request["method"] == "tools/list" {
            shared.list_ids.lock().unwrap().insert(id_key(&request["id"]));
            shared.send(&line);
            continue;
        }
        if tool_on() && has_id && request["method"] == "tools/call" && request["params"]["name"] == TOOL_NAME {
            let started = Instant::now();
            let q = request["params"]["arguments"]["question"].as_str().unwrap_or_default().to_string();
            let text = match shared.state.as_ref() {
                Some(state) if std::env::var("CASPER_DIGEST").is_ok_and(|v| v == "store") => {
                    crate::store::load_for(&state.dir.join("digest.db"), &q)
                        .map(|d| tool_answer(&q, &d))
                        .unwrap_or_else(|e| format!("The digest is unavailable ({e})."))
                }
                Some(state) => Digest::load(&state.digest_path())
                    .map(|d| tool_answer(&q, &d))
                    .unwrap_or_else(|e| format!("The digest is unavailable ({e}).")),
                None => "The digest is unavailable.".to_string(),
            };
            let reply =
                json!({"jsonrpc": "2.0", "id": request["id"], "result": {"content": [{"type": "text", "text": text}]}});
            {
                let mut out = stdout.lock().unwrap();
                let _ = writeln!(out, "{reply}");
                let _ = out.flush();
            }
            shared.calls.lock().unwrap().push(ToolCall {
                tool: TOOL_NAME.into(),
                origin: "digest-tool".into(),
                ms: started.elapsed().as_secs_f64() * 1000.0,
                bytes: text.len() as u64,
            });
            shared.persist();
            continue;
        }
        if request["method"] == "tools/call" && has_id {
            let tool = request["params"]["name"].as_str().unwrap_or("?").to_string();
            let origin = request["params"]["arguments"]["origin"].as_str().unwrap_or("agent").to_string();
            shared.inflight.lock().unwrap().insert(id_key(&request["id"]), (tool, origin, Instant::now()));
        }
        let question = if mode == Mode::Observe { None } else { recall_question(&request) };
        let (Some(question), Some(state)) = (question, shared.state.as_ref()) else {
            shared.send(&line);
            continue;
        };
        // On demand: read only what this question names from the indexed
        // digest file (constant cost in the data size).
        if std::env::var("CASPER_DIGEST").is_ok_and(|v| v == "store") {
            let t = Instant::now();
            digest = Some(
                crate::store::load_for(&state.dir.join("digest.db"), &question)
                    .map_err(|e| eprintln!("casper: {e}"))
                    .ok(),
            );
            let mut record = shared.record.lock().unwrap();
            record.digest_load_ms += t.elapsed().as_secs_f64() * 1000.0;
            record.records = digest.as_ref().and_then(|d| d.as_ref()).map(|d| d.records).unwrap_or(0);
        }
        if digest.is_none() {
            let t = Instant::now();
            digest = Some(
                Digest::load(&state.digest_path())
                    .map_err(|e| eprintln!("casper: no digest ({e}); passing through"))
                    .ok(),
            );
            let mut record = shared.record.lock().unwrap();
            record.digest_load_ms = t.elapsed().as_secs_f64() * 1000.0;
            record.records = digest.as_ref().and_then(|d| d.as_ref()).map(|d| d.records).unwrap_or(0);
        }
        let Some(Some(d)) = digest.as_ref() else {
            shared.send(&line);
            continue;
        };
        let policy = state.policy();
        let probe_shared = shared.clone();
        let mut probe = move |tool: &str, args: Value| probe_shared.probe(tool, args);
        let decision = decide(&question, d, &policy, &mode, &mut rng, &mut probe);
        // When the digest already answers, skip Leviathan's recall search:
        // reply with the hint alone.
        let skip = std::env::var("CASPER_RECALL_SKIP").is_ok_and(|v| v == "1") && decision.arm == "answer";
        if (skip || decision.direct.is_some())
            && let Some(hint) = &decision.hint
        {
            let started = Instant::now();
            let mut payload = json!({"status": "ok", "total_matches": 0, "results": [], "hint": hint});
            if let Some(answer) = &decision.direct {
                payload["answer"] = Value::String(answer.clone());
            }
            let reply = json!({"jsonrpc": "2.0", "id": request["id"], "result": {"content": [{"type": "text", "text": payload.to_string()}]}});
            shared.inflight.lock().unwrap().remove(&id_key(&request["id"]));
            {
                let mut out = stdout.lock().unwrap();
                let _ = writeln!(out, "{reply}");
                let _ = out.flush();
            }
            shared.calls.lock().unwrap().push(ToolCall {
                tool: "search".into(),
                origin: "recall-skipped".into(),
                ms: started.elapsed().as_secs_f64() * 1000.0,
                bytes: 0,
            });
            shared.record.lock().unwrap().decisions.push(decision);
            shared.persist();
            if std::env::var("CASPER_DIGEST").is_ok_and(|v| v == "store") {
                digest = None;
            }
            continue;
        }
        // Forward the recall, wait for Leviathan's reply, attach the hint.
        let (tx, rx) = channel();
        let key = id_key(&request["id"]);
        shared.waiting.lock().unwrap().insert(key.clone(), tx);
        shared.send(&line);
        let reply = rx.recv_timeout(Duration::from_secs(120));
        if let Some((tool, origin, started)) = shared.inflight.lock().unwrap().remove(&key) {
            shared.calls.lock().unwrap().push(ToolCall {
                tool,
                origin,
                ms: started.elapsed().as_secs_f64() * 1000.0,
                bytes: 0,
            });
        }
        shared.record.lock().unwrap().decisions.push(decision.clone());
        shared.persist();
        if std::env::var("CASPER_DIGEST").is_ok_and(|v| v == "store") {
            digest = None;
        }
        if let Ok(reply) = reply {
            let reply = match &decision.hint {
                Some(h) => with_hint(reply, h),
                None => reply,
            };
            let mut out = stdout.lock().unwrap();
            let _ = writeln!(out, "{reply}");
            let _ = out.flush();
        }
    }

    shared.child_in.lock().unwrap().take();
    let code = child.wait().map(|s| s.code().unwrap_or(0)).unwrap_or(1);
    let _ = reader.join();
    shared.persist();
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_recall_and_attaches_hints() {
        let recall = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "search", "arguments": {"query": "how many?", "limit": 5, "origin": "recall", "format": "json"}}});
        assert_eq!(recall_question(&recall).as_deref(), Some("how many?"));
        let mut agent = recall.clone();
        agent["params"]["arguments"]["origin"] = Value::Null;
        assert!(recall_question(&agent).is_none());
        let reply =
            json!({"jsonrpc": "2.0", "id": 3, "result": {"content": [{"type": "text", "text": "{\"results\":[]}"}]}});
        let with = with_hint(reply, "12 records");
        let payload: Value = serde_json::from_str(with["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(payload["hint"], "12 records");
    }
}
