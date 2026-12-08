//! The agent's tool: an MCP server over stdio with two tools.
//!
//! - `casper_describe`: the kinds, fields, values and date range, so the
//!   agent can write requests.
//! - `casper_query`: one structured request, answered by the router.
//!
//! The agent turns a question into a request; Casper answers it exactly
//! (from the cube in microseconds, or from the source).

use std::io::{BufRead, Write};

use serde_json::{Value, json};

use super::router::Router;
use super::{Config, Field};
use crate::cube::Cube;

pub const GRAMMAR: &str = "A request is JSON: {\"kind\": K, \"metric\": count|sum|avg|min|max|distinct|ratio|quantile, \
\"field\": F (not for count), \"field2\": F (ratio: total of field / total of field2), \"q\": 0..1 (quantile; add \"approx\": true for a fast estimate), \
\"where\": {FIELD: VALUE or [VALUES]}, \"numeric\": [\"F>=X\", \"F<Y\"], \"group\": G, \"groups_between\": [LO, HI], \
\"since\": \"YYYY[-MM[-DD]]\", \"until\": \"YYYY[-MM[-DD]]\" (inclusive), \"id_range\": [A, B], \"by\": \"group\" or a field (top rows by count), \"limit\": N}. \
A record by id: {\"kind\": K, \"lookup\": ID}. Use field names and values exactly as described.";

/// What the agent needs to write requests.
pub fn describe(cfg: &Config, cube: Option<&Cube>) -> Value {
    let kinds: Vec<Value> = cfg
        .kinds
        .iter()
        .map(|k| {
            let fields: Vec<String> = cfg.all_filters().into_iter().filter(|f| cfg.field(k, f) != Field::Missing).collect();
            json!({"kind": k.name, "group": k.group, "date": k.date, "id": k.id,
                   "filters": fields, "measures": cfg.measures.iter().chain(cfg.derived.iter()).filter(|m| cfg.field(k, m) != Field::Missing).collect::<Vec<_>>()})
        })
        .collect();
    let mut out = json!({"kinds": kinds, "grammar": GRAMMAR});
    if let Some(c) = cube {
        let s = &c.schema;
        out["values"] = s.facets.iter().map(|(f, v)| (f.clone(), json!(v))).collect::<serde_json::Map<_, _>>().into();
        if let Some((b, v)) = &s.bits_field {
            out["distinct_field"] =
                json!({"field": b, "values": v.len(), "sample": v.iter().take(20).collect::<Vec<_>>()});
        }
        out["groups"] = json!({"count": s.groups.len(), "sample": s.groups.iter().take(40).collect::<Vec<_>>()});
        out["days"] = json!({"first": s.days.iter().min(), "last": s.days.iter().max(), "count": s.days.len()});
        out["records"] = json!(s.records);
    }
    out
}

fn tools(cfg: &Config) -> Value {
    let kinds: Vec<&str> = cfg.kinds.iter().map(|k| k.name.as_str()).collect();
    json!([
        {"name": "casper_describe",
         "description": format!("Kinds of records ({}), their fields, the values of each filter, groups and the date range. Call first.", kinds.join(", ")),
         "inputSchema": {"type": "object", "properties": {}}},
        {"name": "casper_query",
         "description": format!("Answer one analytics question exactly. {GRAMMAR}"),
         "inputSchema": {"type": "object", "properties": {"request": {"type": "object", "description": "The request JSON."}},
                         "required": ["request"]}}
    ])
}

/// Serve MCP (JSON-RPC, one message per line) on stdin/stdout.
pub fn serve(mut router: Router) -> Result<(), String> {
    let stdin = std::io::stdin();
    let mut out = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.map_err(|e| e.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(&line) else { continue };
        let Some(id) = msg.get("id").cloned() else { continue };
        let result = match msg["method"].as_str().unwrap_or("") {
            "initialize" => {
                json!({"protocolVersion": msg["params"]["protocolVersion"].as_str().unwrap_or("2024-11-05"),
                                   "capabilities": {"tools": {}}, "serverInfo": {"name": "casper", "version": env!("CARGO_PKG_VERSION")}})
            }
            "ping" => json!({}),
            "tools/list" => json!({"tools": tools(&router.cfg)}),
            "tools/call" => {
                router.refresh();
                let args = &msg["params"]["arguments"];
                let (text, error) = match msg["params"]["name"].as_str() {
                    Some("casper_describe") => (describe(&router.cfg, router.cube.as_ref()).to_string(), false),
                    Some("casper_query") => {
                        let req = if args["request"].is_object() { args["request"].clone() } else { args.clone() };
                        let req = match req {
                            Value::String(s) => serde_json::from_str(&s).unwrap_or(Value::Null),
                            v => v,
                        };
                        let v = router.ask(&req);
                        (v.to_string(), v.get("error").is_some())
                    }
                    other => (format!("unknown tool {other:?}"), true),
                };
                json!({"content": [{"type": "text", "text": text}], "isError": error})
            }
            other => {
                let e = json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("unknown method {other}")}});
                writeln!(out, "{e}").map_err(|e| e.to_string())?;
                out.flush().map_err(|e| e.to_string())?;
                continue;
            }
        };
        writeln!(out, "{}", json!({"jsonrpc": "2.0", "id": id, "result": result})).map_err(|e| e.to_string())?;
        out.flush().map_err(|e| e.to_string())?;
    }
    Ok(())
}
