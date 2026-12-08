//! The v3 commands.
//!
//! ```text
//! casper setup    --state DIR (--db DIALECT --url URL [--opt k=v]... | FILE...) [--tables a,b] [--threads N]
//!                 [--bitmap on|off]   the bitmap search (index, and the mirror for databases); off: misses go to the source
//! casper build    --config casper.json [--threads N]
//! casper update   --config casper.json         edits, deletes and new rows (and new file bytes) into the cube
//! casper track    --config casper.json         log a database's edits and deletes for `update` (Postgres)
//! casper follow   --config casper.json [--max-updates N] [--max-seconds S]   keep the cube current
//! casper ask      --config casper.json [--request JSON]   (else one request per stdin line)
//! casper selftest --config casper.json [--per-kind N] [--llm]
//! casper learn    --config casper.json [--apply] [--min-weight W] [--no-history]
//! casper generate --config casper.json [--n 30] [--model M] [--env-file PATH]
//! casper serve    --config casper.json         MCP tools for an agent (stdio)
//! casper http                                  HTTP service and admin API (settings from CASPER_* env; see v3::http)
//! ```

use std::collections::{BTreeMap, HashMap};
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};

use super::dialect::{Dialect, Select};
use super::router::Router;
use super::source::{self, Db};
use super::sqlgen::Ctx;
use super::{Config, build, learn, llm, profile, selftest, serve};
use crate::cube2::Refresh;

pub type Flags = HashMap<String, Vec<String>>;

fn get<'a>(f: &'a Flags, k: &str) -> Option<&'a str> {
    f.get(k).and_then(|v| v.last()).map(String::as_str)
}

fn need<'a>(f: &'a Flags, k: &str) -> Result<&'a str, String> {
    get(f, k).ok_or(format!("--{k} is required"))
}

fn threads(f: &Flags) -> usize {
    get(f, "threads")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(4, |n| n.get()))
}

fn config(f: &Flags) -> Result<(Config, PathBuf), String> {
    let p = PathBuf::from(need(f, "config")?);
    Ok((Config::load(&p)?, p))
}

fn now() -> u64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// Run a v3 command; None when `cmd` is not one.
pub fn run(cmd: &str, f: &Flags, rest: &[String]) -> Option<Result<Value, String>> {
    Some(match cmd {
        "setup" => setup(f, rest),
        "build" => (|| {
            let (cfg, _) = config(f)?;
            let (_, r) = build::build(&cfg, threads(f))?;
            Ok(json!(r))
        })(),
        "update" => (|| {
            let (cfg, _) = config(f)?;
            let ingested = if cfg.is_files() { build::ingest_files(&cfg, threads(f), true)? } else { Vec::new() };
            Ok(json!({"ingest": ingested, "update": build::update(&cfg, threads(f))?}))
        })(),
        "track" => (|| {
            let (cfg, _) = config(f)?;
            Ok(json!({"tracking": super::changes::track(&cfg)?, "log": super::changes::TABLE}))
        })(),
        "follow" => follow(f),
        "ask" => (|| {
            let (cfg, _) = config(f)?;
            let mut router = Router::open(cfg)?;
            if let Some(q) = get(f, "request") {
                let q: Value = serde_json::from_str(q).map_err(|e| format!("--request: {e}"))?;
                return Ok(router.ask(&q));
            }
            for line in std::io::stdin().lock().lines() {
                let line = line.map_err(|e| e.to_string())?;
                if line.trim().is_empty() {
                    continue;
                }
                router.refresh();
                let v = match serde_json::from_str::<Value>(&line) {
                    Ok(q) => router.ask(&q),
                    Err(e) => json!({"error": e.to_string()}),
                };
                println!("{v}");
            }
            Ok(json!({"done": true}))
        })(),
        "selftest" => (|| {
            let (cfg, _) = config(f)?;
            let mut router = Router::open(cfg)?;
            let cube = router.cube.as_ref().ok_or("build the cube first")?;
            let per_kind = get(f, "per-kind").and_then(|v| v.parse().ok()).unwrap_or(200);
            let mut reqs = selftest::generate(cube, per_kind);
            if f.contains_key("llm") {
                let p = router.cfg.state_dir().join("llm_requests.json");
                let items: Vec<Value> =
                    serde_json::from_slice(&std::fs::read(&p).map_err(|e| format!("{}: {e}", p.display()))?)
                        .map_err(|e| e.to_string())?;
                reqs.extend(items.into_iter().map(|i| i["request"].clone()));
            }
            let r = selftest::run(&mut router, &reqs)?;
            let mut v = json!(r);
            v["failures"] = json!(r.failures.iter().take(5).collect::<Vec<_>>());
            Ok(v)
        })(),
        "learn" => (|| {
            let (cfg, path) = config(f)?;
            let mut conn = match (&cfg.source.db, f.contains_key("no-history")) {
                (Some(db), false) => Some(source::connect(db)?),
                _ => None,
            };
            let mut report = learn::suggest(&cfg, conn.as_mut().map(|c| c.as_mut() as &mut dyn source::Conn));
            if f.contains_key("apply") {
                let mut router = Router::open(cfg)?;
                let min = get(f, "min-weight").and_then(|v| v.parse().ok()).unwrap_or(2.0);
                let new = learn::apply(&mut router, &mut report, min)?;
                if !report.applied.is_empty() {
                    new.save(&path)?;
                    let (_, b) = build::build(&new, threads(f))?;
                    return Ok(json!({"learn": report, "build": b}));
                }
            }
            Ok(json!(report))
        })(),
        "generate" => (|| {
            let (cfg, _) = config(f)?;
            let router = Router::open(cfg.clone())?;
            let key = llm::key(get(f, "env-file"))?;
            let n = get(f, "n").and_then(|v| v.parse().ok()).unwrap_or(30);
            let (keep, dropped) =
                llm::generate(&cfg, router.cube.as_ref(), n, get(f, "model").unwrap_or(llm::DEFAULT_MODEL), &key)?;
            // Ask them, so their misses count as expected workload.
            let mut router = Router::open(cfg)?;
            router.origin = "llm".into();
            let mut sources: BTreeMap<String, u64> = BTreeMap::new();
            for it in &keep {
                let v = router.ask(&it["request"]);
                *sources.entry(v["source"].as_str().unwrap_or("?").to_string()).or_default() += 1;
            }
            Ok(json!({"kept": keep.len(), "dropped": dropped, "answered_from": sources,
                      "examples": keep.iter().take(5).collect::<Vec<_>>()}))
        })(),
        "serve" => (|| {
            let (cfg, _) = config(f)?;
            serve::serve(Router::open(cfg)?)?;
            Ok(json!({"done": true}))
        })(),
        "http" => super::http::run(),
        _ => return None,
    })
}

fn setup(f: &Flags, rest: &[String]) -> Result<Value, String> {
    let state = need(f, "state")?;
    std::fs::create_dir_all(state).map_err(|e| e.to_string())?;
    let source = match get(f, "db") {
        Some(d) => {
            let dialect: Dialect = serde_json::from_value(json!(d)).map_err(|_| format!("unknown database {d}"))?;
            let options = f
                .get("opt")
                .into_iter()
                .flatten()
                .filter_map(|kv| kv.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())))
                .collect();
            super::Source {
                db: Some(Db { dialect, url: get(f, "url").unwrap_or_default().into(), options }),
                files: Vec::new(),
            }
        }
        None if !rest.is_empty() => profile::files_source(rest),
        None => return Err("give --db DIALECT --url URL, or files".into()),
    };
    let only: Option<Vec<String>> = get(f, "tables").map(|t| t.split(',').map(String::from).collect());
    let bitmap = match get(f, "bitmap") {
        None | Some("on") => true,
        Some("off") => false,
        Some(v) => return Err(format!("--bitmap {v}: give on or off")),
    };
    let started = Instant::now();
    let (mut cfg, profiles) = profile::setup(source, state, only.as_deref(), threads(f))?;
    cfg.bitmap = bitmap;
    let path = get(f, "out").map(PathBuf::from).unwrap_or_else(|| Path::new(state).join("casper.json"));
    cfg.save(&path)?;
    Ok(json!({"config": path, "ms": started.elapsed().as_millis() as u64, "kinds": cfg.kinds, "filters": cfg.filters,
              "bits": cfg.bits, "measures": cfg.measures, "joins": cfg.joins, "ranges": cfg.ranges.len(), "bitmap": cfg.bitmap,
              "tables": profiles.iter().map(|p| json!({"table": p.name, "rows": p.rows})).collect::<Vec<_>>(),
              "notes": cfg.notes}))
}

/// Rows above the cube's watermarks (databases), or new bytes (files).
fn pending(cfg: &Config) -> Result<u64, String> {
    if cfg.is_files() {
        let mut n = 0u64;
        for t in &cfg.source.files {
            let meta = super::store::Meta::load(&cfg.store_dir(&t.name)).ok();
            for p in &t.paths {
                let size = std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
                let done = meta.as_ref().and_then(|m| m.sources.iter().find(|s| s.path == *p)).map_or(0, |s| s.offset);
                n += size.saturating_sub(done);
            }
        }
        return Ok(n);
    }
    let cube = crate::cube::Cube::load(&cfg.cube_file())?;
    let db = cfg.source.db.as_ref().ok_or("no database")?;
    let mut conn = source::connect(db)?;
    let mut total = 0;
    for k in &cfg.kinds {
        let Some(id) = &k.id else { continue };
        let c = Ctx::new(cfg, k, conn.dialect());
        let w = cube.schema.watermark.get(&k.name).copied().unwrap_or(0);
        let sel = Select {
            cols: vec!["COUNT(*)".into()],
            from: c.from(),
            wh: vec![format!("{} > {w}", c.col(id))],
            ..Default::default()
        };
        total += conn.query(&sel.render(c.d))?.first().and_then(|r| r[0].i64()).unwrap_or(0) as u64;
    }
    Ok(total)
}

fn follow(f: &Flags) -> Result<Value, String> {
    let (cfg, _) = config(f)?;
    let t = threads(f);
    let max_updates = get(f, "max-updates").and_then(|v| v.parse::<u64>().ok());
    let max_seconds = get(f, "max-seconds").and_then(|v| v.parse::<f64>().ok());
    let started = Instant::now();
    if crate::cube::Cube::load(&cfg.cube_file()).is_err() {
        if cfg.is_files() {
            build::ingest_files(&cfg, t, true)?;
        }
        let (_, r) = build::build(&cfg, t)?;
        println!("{}", json!({"at": now(), "event": "build", "report": r}));
    }
    let (check, min_rows) = match cfg.refresh {
        Refresh::Interval { every_ms } => (every_ms, 0),
        Refresh::Rows { min_new_rows, check_every_ms } => (check_every_ms, min_new_rows.max(1)),
    };
    let mut updates = 0u64;
    loop {
        if max_updates.is_some_and(|m| updates >= m)
            || max_seconds.is_some_and(|s| started.elapsed().as_secs_f64() >= s)
        {
            break;
        }
        let waiting = match pending(&cfg) {
            Ok(n) => n,
            Err(e) => {
                println!("{}", json!({"at": now(), "event": "error", "error": e}));
                0
            }
        };
        if waiting > 0 && waiting >= min_rows.min(if cfg.is_files() { 1 } else { min_rows }) {
            let t0 = Instant::now();
            let ingest = if cfg.is_files() { build::ingest_files(&cfg, t, true)? } else { Vec::new() };
            match build::update(&cfg, t) {
                Ok(r) => {
                    updates += 1;
                    println!(
                        "{}",
                        json!({"at": now(), "event": "update", "pending": waiting, "rows": r.rows,
                                          "mode": r.mode, "ms": t0.elapsed().as_millis() as u64,
                                          "ingested": ingest.iter().map(|i| i.rows_added).sum::<u64>()})
                    );
                }
                Err(e) => println!("{}", json!({"at": now(), "event": "error", "error": e})),
            }
        }
        std::thread::sleep(Duration::from_millis(check.max(10)));
    }
    Ok(json!({"updates": updates, "seconds": started.elapsed().as_secs_f64()}))
}
