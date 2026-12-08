//! `casper`: build Casper's digest, train it, merge priors, record rewards,
//! and inspect decisions.
//!
//! ```text
//! casper digest   --state DIR --index INDEX.db      (writes digest.json and digest.db)
//! casper digest-db --state DIR                   digest.db from an existing digest.json
//! casper selfplay --state DIR [--questions 300] [--seed 1]
//! casper prior    --out PRIOR.json DIR...          merge the policies of other states
//! casper seed     --state DIR --prior PRIOR.json   start a state's policy from a prior
//! casper reward   --state DIR --run RUN --tokens N --seconds S [--requests R]
//! casper train-log --state DIR --runs RUNS.jsonl --questions Q.jsonl --out P.json   a policy from logged runs
//! casper cube     --state DIR --index INDEX.db [--derived a/b,...]   build the cube (C7)
//! casper cube-serve --state DIR [--file cube.json|cube2.bin]   answer one JSON request per line on stdin
//! casper cube2-native --state DIR --index INDEX.db [--derived a/b] [--threads N]   cube v2 from a Leviathan index
//! casper cube2-duckdb --state DIR --db DB --tables .. --group .. --date .. --id .. --filters .. --measures ..   cube v2, added up by DuckDB
//! casper cube2-update --state DIR --db DB (same spec)   add the rows above the cube's watermark
//! casper watch    --config casper.json [--max-updates N] [--max-seconds S]   keep a cube current (by time or by new rows)
//! casper hint     --state DIR [--mode MODE] QUESTION
//! casper eval     --state DIR --questions FILE.jsonl   score every arm on gold questions (no LLM)
//! casper parity   --state DIR --questions FILE.jsonl [--wrap FILE]   digest.db gives the same hints as digest.json
//! ```

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use casper::digest::Digest;
use casper::features::DIM;
use casper::policy::Policy;
use casper::rng::Rng;
use casper::selfplay::{self, carries};
use casper::state::{Experience, State};
use casper::{Mode, Weights, arms, decide, question};
use serde_json::{Value, json};

struct Args {
    flags: HashMap<String, Vec<String>>,
    rest: Vec<String>,
}

impl Args {
    fn parse(raw: Vec<String>) -> Args {
        let mut flags: HashMap<String, Vec<String>> = HashMap::new();
        let mut rest = Vec::new();
        let mut it = raw.into_iter().peekable();
        while let Some(a) = it.next() {
            if a == "-h" {
                flags.entry("help".to_string()).or_default().push(String::new());
                continue;
            }
            match a.strip_prefix("--") {
                Some(name) => {
                    if let Some((k, v)) = name.split_once('=') {
                        flags.entry(k.to_string()).or_default().push(v.to_string());
                    } else if matches!(name, "apply" | "no-history" | "llm" | "help" | "all")
                        || it.peek().is_none_or(|next| next.starts_with("--"))
                    {
                        flags.entry(name.to_string()).or_default().push(String::new());
                    } else {
                        let value = it.next().unwrap_or_default();
                        flags.entry(name.to_string()).or_default().push(value);
                    }
                }
                None => rest.push(a),
            }
        }
        Args { flags, rest }
    }
    fn get(&self, k: &str) -> Option<&str> {
        self.flags.get(k).and_then(|v| v.last()).map(String::as_str)
    }
    fn need(&self, k: &str) -> Result<&str, String> {
        self.get(k).ok_or_else(|| format!("--{k} is required"))
    }
    fn num(&self, k: &str, d: f64) -> f64 {
        self.get(k).and_then(|v| v.parse().ok()).unwrap_or(d)
    }
    fn state(&self) -> Result<State, String> {
        State::open(PathBuf::from(self.need("state")?)).map_err(|e| e.to_string())
    }
}

fn run(cmd: &str, a: Args) -> Result<Value, String> {
    match cmd {
        "digest" => {
            let state = a.state()?;
            let d = Digest::build(std::path::Path::new(a.need("index")?))?;
            let bytes = d.save(&state.digest_path())?;
            casper::store::write(&d, &state.dir.join("digest.db"))?;
            Ok(json!({"records": d.records, "groups": d.groups.len(), "filters": d.filters.len(),
                      "numeric": d.numeric, "kinds": d.kinds, "build_ms": d.build_ms, "bytes": bytes}))
        }
        "digest-db" => {
            let state = a.state()?;
            let d = Digest::load(&state.digest_path())?;
            let started = Instant::now();
            let bytes = casper::store::write(&d, &state.dir.join("digest.db"))?;
            Ok(json!({"bytes": bytes, "ms": started.elapsed().as_millis() as u64}))
        }
        "selfplay" => {
            let state = a.state()?;
            let d = Digest::load(&state.digest_path())?;
            let n = a.num("questions", 300.0) as usize;
            let seed = a.num("seed", 1.0) as u64;
            let started = Instant::now();
            let scores =
                state.with_policy_lock(|p| selfplay::train(&d, p, n, seed, Default::default(), Weights::default()))?;
            Ok(json!({"questions": n, "ms": started.elapsed().as_millis() as u64, "arms": scores}))
        }
        "prior" => {
            let out = PathBuf::from(a.need("out")?);
            let mut prior = Policy::new(DIM);
            for dir in &a.rest {
                let p = State::open(PathBuf::from(dir)).map_err(|e| e.to_string())?.policy();
                prior.absorb(&p, 1.0);
            }
            prior.save(&out).map_err(|e| e.to_string())?;
            Ok(json!({"prior": out, "from": a.rest}))
        }
        "seed" => {
            let state = a.state()?;
            let prior = Policy::load(std::path::Path::new(a.need("prior")?), DIM);
            let w = a.num("weight", 1.0);
            state.with_policy_lock(|p| p.absorb(&prior, w))?;
            Ok(json!({"seeded": state.dir}))
        }
        "reward" => {
            let state = a.state()?;
            let run = a.need("run")?;
            let record = state.load_run(run)?;
            let (tokens, seconds, requests) = (a.num("tokens", 0.0), a.num("seconds", 0.0), a.num("requests", 0.0));
            let lookup_ms = record.lookup_ms();
            let w = Weights::default();
            let reward = w.reward_with(tokens, seconds, lookup_ms, requests);
            let learn = record.mode == format!("{:?}", Mode::Learn);
            let mut learned = Vec::new();
            for d in record.decisions.iter().filter(|d| d.features.len() == DIM) {
                if learn && state.policy().has(&d.arm) {
                    state.with_policy_lock(|p| p.update(&d.arm, &d.features, reward, 1.0))?;
                }
                learned.push(d.arm.clone());
                state
                    .append_experience(&Experience {
                        run_id: run.to_string(),
                        arm: d.arm.clone(),
                        features: d.features.clone(),
                        reward,
                        tokens,
                        seconds,
                        lookup_ms,
                        learned: learn,
                        source: "run".into(),
                    })
                    .map_err(|e| e.to_string())?;
            }
            Ok(json!({"run": run, "reward": reward, "lookup_ms": lookup_ms, "arms": learned, "learned": learn}))
        }
        "cube" => {
            let state = a.state()?;
            let derived: Vec<String> = a
                .get("derived")
                .map(|d| d.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect())
                .unwrap_or_default();
            let cube = casper::cube::Cube::build(std::path::Path::new(a.need("index")?), &derived)?;
            let bytes = cube.save(&state.dir.join("cube.json"))?;
            Ok(json!({"records": cube.schema.records, "cells": cube.cells(), "days": cube.schema.days.len(),
                      "groups": cube.schema.groups.len(), "facets": cube.schema.facets.iter().map(|(f, v)| (f, v.len())).collect::<Vec<_>>(),
                      "bits_field": cube.schema.bits_field.as_ref().map(|(f, v)| (f, v.len())), "measures": cube.schema.measures,
                      "build_ms": cube.schema.build_ms, "bytes": bytes}))
        }
        "cube-sql" => {
            // The cube from plain SQL tables (when Leviathan's index is not ready).
            let state = a.state()?;
            let list = |k: &str| -> Vec<String> {
                a.get(k)
                    .map(|d| d.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect())
                    .unwrap_or_default()
            };
            let cube = casper::cube::Cube::build_sql(
                std::path::Path::new(a.need("db")?),
                &list("tables"),
                a.need("group")?,
                a.need("date")?,
                a.need("id")?,
                &list("filters"),
                &list("measures"),
                &list("derived"),
            )?;
            let bytes = cube.save(&state.dir.join("cube.json"))?;
            Ok(json!({"records": cube.schema.records, "cells": cube.cells(), "days": cube.schema.days.len(),
                      "groups": cube.schema.groups.len(), "facets": cube.schema.facets.iter().map(|(f, v)| (f, v.len())).collect::<Vec<_>>(),
                      "bits_field": cube.schema.bits_field.as_ref().map(|(f, v)| (f, v.len())), "measures": cube.schema.measures,
                      "build_ms": cube.schema.build_ms, "bytes": bytes, "source": "sql"}))
        }
        "cube2-native" => {
            let state = a.state()?;
            let list = |k: &str| -> Vec<String> {
                a.get(k)
                    .map(|d| d.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect())
                    .unwrap_or_default()
            };
            let threads =
                a.num("threads", std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4) as f64) as usize;
            let below = a.get("below").and_then(|b| b.parse().ok());
            let cube =
                casper::cube2::build_native(std::path::Path::new(a.need("index")?), &list("derived"), threads, below)?;
            let t = Instant::now();
            let bytes = casper::cube2::write(&cube, &state.dir.join("cube2.bin"))?;
            Ok(json!({"records": cube.schema.records, "cells": cube.cells(), "days": cube.schema.days.len(),
                      "groups": cube.schema.groups.len(), "build_ms": cube.schema.build_ms, "write_ms": t.elapsed().as_millis() as u64,
                      "bytes": bytes, "threads": threads, "source": "leviathan"}))
        }
        "cube2-duckdb" | "cube2-update" => {
            #[cfg(feature = "duckdb")]
            {
                let state = a.state()?;
                let list = |k: &str| -> Vec<String> {
                    a.get(k)
                        .map(|d| d.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect())
                        .unwrap_or_default()
                };
                let spec = casper::cube2::SqlSpec {
                    tables: list("tables"),
                    group: a.need("group")?.to_string(),
                    date: a.need("date")?.to_string(),
                    id: a.need("id")?.to_string(),
                    filters: list("filters"),
                    measures: list("measures"),
                    derived: list("derived"),
                    joins: match a.get("joins") {
                        Some(j) => serde_json::from_str(j).map_err(|e| format!("--joins: {e}"))?,
                        None => Vec::new(),
                    },
                    ranges: Vec::new(),
                    extra: Vec::new(),
                };
                let db = std::path::Path::new(a.need("db")?);
                let file = state.dir.join("cube2.bin");
                let started = Instant::now();
                let (cube, added) = if cmd == "cube2-update" {
                    casper::cube2::update_duckdb(&file, db, &spec)?
                } else {
                    let below = a.get("below").and_then(|b| b.parse().ok());
                    let c = casper::cube2::build_duckdb(db, &spec, below)?;
                    let n = c.schema.records;
                    (c, n)
                };
                let compute_ms = started.elapsed().as_millis() as u64;
                let t = Instant::now();
                let bytes = casper::cube2::write(&cube, &file)?;
                Ok(
                    json!({"records": cube.schema.records, "added": added, "cells": cube.cells(), "days": cube.schema.days.len(),
                          "groups": cube.schema.groups.len(), "compute_ms": compute_ms, "write_ms": t.elapsed().as_millis() as u64,
                          "bytes": bytes, "watermark": cube.schema.watermark, "source": "duckdb"}),
                )
            }
            #[cfg(not(feature = "duckdb"))]
            {
                Err("built without the duckdb feature".to_string())
            }
        }
        "watch" => {
            #[cfg(feature = "duckdb")]
            {
                use std::io::Write as _;
                let cfg: casper::cube2::WatchConfig =
                    serde_json::from_str(&std::fs::read_to_string(a.need("config")?).map_err(|e| e.to_string())?)
                        .map_err(|e| format!("config: {e}"))?;
                let spec = cfg.spec();
                let dir = PathBuf::from(&cfg.state);
                std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                let file = dir.join("cube2.bin");
                let db = std::path::Path::new(&cfg.db);
                let (max_updates, max_seconds) =
                    (a.num("max-updates", f64::INFINITY), a.num("max-seconds", f64::INFINITY));
                let log = |mut v: Value| {
                    v["at"] = json!(
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs_f64())
                            .unwrap_or(0.0)
                    );
                    let mut out = std::io::stdout().lock();
                    let _ = writeln!(out, "{v}");
                    let _ = out.flush();
                };
                let mut watermark = if file.exists() {
                    casper::cube::Cube::load(&file)?.schema.watermark
                } else {
                    let t = Instant::now();
                    let cube = casper::cube2::build_duckdb(db, &spec, None)?;
                    casper::cube2::write(&cube, &file)?;
                    log(
                        json!({"event": "build", "records": cube.schema.records, "ms": t.elapsed().as_millis() as u64}),
                    );
                    cube.schema.watermark
                };
                let started = Instant::now();
                let (mut updates, mut checks) = (0u64, 0u64);
                while (updates as f64) < max_updates && started.elapsed().as_secs_f64() < max_seconds {
                    let (wait, threshold) = match cfg.refresh {
                        casper::cube2::Refresh::Interval { every_ms } => (every_ms, 1),
                        casper::cube2::Refresh::Rows { min_new_rows, check_every_ms } => {
                            (check_every_ms, min_new_rows.max(1))
                        }
                    };
                    if wait > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(wait));
                    }
                    checks += 1;
                    // A writer may hold the database; try again next time.
                    let pending = match casper::cube2::new_rows_duckdb(db, &spec, &watermark) {
                        Ok(n) => n,
                        Err(e) => {
                            log(json!({"event": "busy", "error": e}));
                            continue;
                        }
                    };
                    if pending < threshold {
                        continue;
                    }
                    let t = Instant::now();
                    match casper::cube2::update_duckdb(&file, db, &spec) {
                        Ok((cube, added)) => {
                            casper::cube2::write(&cube, &file)?;
                            watermark = cube.schema.watermark.clone();
                            updates += 1;
                            log(json!({"event": "update", "added": added, "records": cube.schema.records,
                                       "ms": t.elapsed().as_millis() as u64, "after_s": started.elapsed().as_secs_f64()}));
                        }
                        Err(e) => log(json!({"event": "busy", "error": e})),
                    }
                }
                Ok(json!({"event": "stopped", "updates": updates, "checks": checks, "watermark": watermark}))
            }
            #[cfg(not(feature = "duckdb"))]
            {
                Err("built without the duckdb feature".to_string())
            }
        }
        "cube-serve" => {
            use std::io::{BufRead, Write};
            let state = a.state()?;
            let started = Instant::now();
            let path = state.dir.join(a.get("file").unwrap_or("cube.json"));
            let mut cube = casper::cube::Cube::load(&path)?;
            let modified = |p: &std::path::Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
            let mut seen = modified(&path);
            let load_ms = started.elapsed().as_secs_f64() * 1000.0;
            let stdout = std::io::stdout();
            let mut out = stdout.lock();
            let _ = writeln!(out, "{}", json!({"ready": true, "load_ms": load_ms, "cells": cube.cells()}));
            let _ = out.flush();
            for line in std::io::stdin().lock().lines().map_while(Result::ok) {
                // A watched cube is replaced by rename: pick the new one up.
                let now = modified(&path);
                if now != seen
                    && let Ok(c) = casper::cube::Cube::load(&path)
                {
                    cube = c;
                    seen = now;
                }
                let t = Instant::now();
                let mut reply = match serde_json::from_str::<Value>(&line) {
                    Ok(q) => cube.answer(&q),
                    Err(e) => json!({"covered": false, "reason": format!("bad request: {e}")}),
                };
                reply["us"] = json!(t.elapsed().as_secs_f64() * 1e6);
                let _ = writeln!(out, "{reply}");
                let _ = out.flush();
            }
            Ok(json!({"served": true}))
        }
        "train-log" => {
            // Each logged run: the arm it used (forced, or none) and what it
            // cost. Features come from this state's digest, as at run time.
            let state = a.state()?;
            let d = Digest::load(&state.digest_path())?;
            let qtext = std::fs::read_to_string(a.need("questions")?).map_err(|e| e.to_string())?;
            let questions: HashMap<String, String> = qtext
                .lines()
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .map(|q| {
                    (
                        q["qid"].as_str().unwrap_or_default().to_string(),
                        q["question"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect();
            let runs = std::fs::read_to_string(a.need("runs")?).map_err(|e| e.to_string())?;
            let w = Weights::default();
            let mut p = Policy::new(DIM);
            let mut used: HashMap<String, u64> = HashMap::new();
            for line in runs.lines().filter(|l| !l.trim().is_empty()) {
                let r: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
                let Some(question) = r["qid"].as_str().and_then(|q| questions.get(q)) else { continue };
                let arm = match r["condition"].as_str().unwrap_or_default() {
                    "B0" => "none".to_string(),
                    c => match c.strip_prefix("oracle:") {
                        Some(arm) => arm.to_string(),
                        None => continue,
                    },
                };
                let f = |k: &str| r[k].as_f64().unwrap_or(0.0);
                let reward = w.reward_with(f("tokens"), f("seconds"), f("lookup_ms"), f("requests"));
                let x = casper::context(question, &d).x;
                p.update(&arm, &x, reward, 1.0);
                // The trusted wording carries the same facts: start it where `answer` is.
                if arm == "answer" {
                    p.update("answer_exact", &x, reward, 1.0);
                }
                *used.entry(arm).or_default() += 1;
            }
            let out = PathBuf::from(a.need("out")?);
            p.save(&out).map_err(|e| e.to_string())?;
            Ok(json!({"out": out, "runs": used}))
        }
        "hint" => {
            let state = a.state()?;
            let d = Digest::load(&state.digest_path())?;
            let mode = Mode::parse(a.get("mode").unwrap_or("frozen"))?;
            let q = a.rest.join(" ");
            let mut no_probe = |_: &str, _: Value| None;
            let decision = decide(&q, &d, &state.policy(), &mode, &mut Rng::from_entropy(), &mut no_probe);
            serde_json::to_value(decision).map_err(|e| e.to_string())
        }
        "eval" => {
            let state = a.state()?;
            let d = Digest::load(&state.digest_path())?;
            let text = std::fs::read_to_string(a.need("questions")?).map_err(|e| e.to_string())?;
            let mut rows = Vec::new();
            let mut no_probe = |_: &str, _: Value| None;
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                let q: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
                let question_text = q["question"].as_str().unwrap_or_default();
                let answer = match &q["answer"] {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => casper::text::number(n.as_f64().unwrap_or(0.0)),
                    other => other.to_string(),
                };
                let started = Instant::now();
                let p = question::parse(question_text, &d);
                let parse_us = started.elapsed().as_micros() as u64;
                let mut per_arm = serde_json::Map::new();
                for arm in ["answer", "entity", "breakdown", "nudge"] {
                    let t = Instant::now();
                    let hint = arms::hint(arm, question_text, &d, &p, &mut no_probe);
                    let us = t.elapsed().as_micros() as u64;
                    per_arm.insert(
                        arm.to_string(),
                        json!({"available": hint.is_some(), "carries": hint.as_deref().is_some_and(|h| carries(h, &answer)),
                               "tokens": hint.as_deref().map(casper::text::tokens).unwrap_or(0), "lookup_us": us}),
                    );
                }
                let ex = casper::exact::exact(&d, &p);
                rows.push(json!({"qid": q["qid"], "type": q["type"], "parse_us": parse_us, "groups": p.groups, "filters": p.filters,
                                 "years": p.years, "family": p.family, "distinct_field": p.distinct_field, "arms": per_arm,
                                 "exact": ex.as_ref().map(|e| &e.value), "exact_text": ex.as_ref().map(|e| &e.text),
                                 "answer": answer}));
            }
            Ok(Value::Array(rows))
        }
        "parity" => {
            let state = a.state()?;
            let full = Digest::load(&state.digest_path())?;
            let db = state.dir.join("digest.db");
            let text = std::fs::read_to_string(a.need("questions")?).map_err(|e| e.to_string())?;
            let wrap = match a.get("wrap") {
                Some(f) => std::fs::read_to_string(f).map_err(|e| e.to_string())?,
                None => "{question}".into(),
            };
            let (mut same, mut differ, mut load_ms) = (0, Vec::new(), Vec::new());
            let mut no_probe = |_: &str, _: Value| None;
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                let q: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
                let wrapped = wrap.replace("{question}", q["question"].as_str().unwrap_or_default());
                let qt = wrapped.as_str();
                let started = Instant::now();
                let part = casper::store::load_for(&db, qt)?;
                load_ms.push(started.elapsed().as_secs_f64() * 1000.0);
                let (pf, pp) = (question::parse(qt, &full), question::parse(qt, &part));
                let ok = ["answer", "entity", "breakdown", "nudge"].iter().all(|arm| {
                    arms::hint(arm, qt, &full, &pf, &mut no_probe) == arms::hint(arm, qt, &part, &pp, &mut no_probe)
                }) && casper::exact::exact(&full, &pf) == casper::exact::exact(&part, &pp);
                if ok { same += 1 } else { differ.push(q["qid"].clone()) }
            }
            load_ms.sort_by(f64::total_cmp);
            let median = load_ms.get(load_ms.len() / 2).copied().unwrap_or(0.0);
            Ok(json!({"same": same, "differ": differ, "median_load_ms": median, "max_load_ms": load_ms.last()}))
        }
        other => Err(format!("unknown command {other:?}; see `casper help`")),
    }
}

const HELP_PRIMARY: &str = "\
Casper — exact-answer OLAP cube, bitmap search, and MCP/HTTP router.

Usage: casper <command> [options]

Commands:
  setup     --state DIR (--db DIALECT --url URL [--opt k=v]... | FILE...) [--tables a,b] [--threads N] [--bitmap on|off] [--out PATH]
            Profile a database or CSV/JSON files and write casper.json
  build     --config PATH [--threads N]
            Build the cube, column mirror (databases), and bitmap index
  update    --config PATH [--threads N]
            Apply logged edits/deletes and new rows (or appended file bytes)
  track     --config PATH
            Install change-log table and triggers (Postgres)
  follow    --config PATH [--threads N] [--max-updates N] [--max-seconds S]
            Keep the cube current as data arrives
  ask       --config PATH [--request JSON]
            Answer one JSON request (or one request per stdin line)
  selftest  --config PATH [--per-kind N] [--llm]
            Verify cube answers against the source and record trusted shapes
  learn     --config PATH [--apply] [--min-weight W] [--no-history] [--threads N]
            Suggest (and with --apply, add and rebuild) cube improvements from misses and query history
  generate  --config PATH [--n 30] [--model M] [--env-file PATH]
            Ask an LLM (via OPENROUTER_API_KEY) to propose representative requests from the schema
  serve     --config PATH
            Run the MCP server over stdio (tools: casper_describe, casper_query)
  http      Serve the agent query API and admin API over HTTP (configured via CASPER_* env vars)

Options:
  -h, --help     Show help (also: `casper help <command>`, `casper <command> --help`, `casper help legacy`)
  -V, --version  Show version";

const HELP_LEGACY: &str = "\
Legacy prototype commands (C1-C6):
  digest        --state DIR --index INDEX.db
  digest-db     --state DIR
  selfplay      --state DIR [--questions 300] [--seed 1]
  prior         --out PRIOR.json DIR...
  seed          --state DIR --prior PRIOR.json
  reward        --state DIR --run RUN --tokens N --seconds S [--requests R]
  train-log     --state DIR --runs RUNS.jsonl --questions Q.jsonl --out P.json
  cube          --state DIR --index INDEX.db [--derived a/b,...]
  cube-serve    --state DIR [--file cube.json|cube2.bin]
  cube2-native  --state DIR --index INDEX.db [--derived a/b] [--threads N]
  cube2-duckdb  --state DIR --db DB --tables .. --group .. --date .. --id .. --filters .. --measures ..
  cube2-update  --state DIR --db DB ...
  watch         --config casper.json [--max-updates N] [--max-seconds S]
  hint          --state DIR [--mode MODE] QUESTION
  eval          --state DIR --questions FILE.jsonl
  parity        --state DIR --questions FILE.jsonl [--wrap FILE]";

fn print_help(topic: Option<&str>) {
    match topic {
        None => println!("{HELP_PRIMARY}"),
        Some("legacy" | "all") => println!("{HELP_PRIMARY}\n\n{HELP_LEGACY}"),
        Some(cmd) => {
            let prefix = format!("  {cmd} ");
            let lines: Vec<&str> = HELP_PRIMARY.lines().chain(HELP_LEGACY.lines()).collect();
            if let Some(i) = lines.iter().position(|l| l.starts_with(&prefix) || l.trim_end() == format!("  {cmd}")) {
                println!("casper {}", lines[i].trim());
                if let Some(next) = lines.get(i + 1)
                    && next.starts_with("            ")
                {
                    println!("  {}", next.trim());
                }
            } else {
                println!("{HELP_PRIMARY}");
            }
        }
    }
}

fn main() -> ExitCode {
    let mut raw: Vec<String> = std::env::args().skip(1).collect();
    if raw.is_empty() || matches!(raw[0].as_str(), "help" | "--help" | "-h") {
        let topic = match raw.get(1).map(String::as_str) {
            Some("--all") => Some("all"),
            other => other,
        };
        print_help(topic);
        return ExitCode::SUCCESS;
    }
    if matches!(raw[0].as_str(), "--version" | "-V" | "version") {
        println!("casper {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let cmd = raw.remove(0);
    let args = Args::parse(raw);
    if args.flags.contains_key("help") {
        print_help(Some(&cmd));
        return ExitCode::SUCCESS;
    }
    let out = match casper::v3::cli::run(&cmd, &args.flags, &args.rest) {
        Some(r) => r,
        None => run(&cmd, args),
    };
    match out {
        Ok(v) => {
            if cmd != "serve" {
                println!("{v}");
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("casper {cmd}: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Args;

    #[test]
    fn parses_boolean_flags_and_equals_syntax() {
        let a = Args::parse(
            ["--apply", "--config", "state/casper.json", "--min-weight=3", "--no-history"]
                .into_iter()
                .map(String::from)
                .collect(),
        );
        assert!(a.flags.contains_key("apply"));
        assert!(a.flags.contains_key("no-history"));
        assert_eq!(a.get("config"), Some("state/casper.json"));
        assert_eq!(a.get("min-weight"), Some("3"));
        assert!(a.rest.is_empty());

        let b = Args::parse(
            ["--state=./state", "--bitmap=off", "trips.csv", "zones.csv"].into_iter().map(String::from).collect(),
        );
        assert_eq!(b.get("state"), Some("./state"));
        assert_eq!(b.get("bitmap"), Some("off"));
        assert_eq!(b.rest, vec!["trips.csv", "zones.csv"]);
    }
}
