//! `casper http`: the HTTP service.
//!
//! Read routes (`CASPER_API_KEY`): describe and query, for an agent's tools.
//! Admin routes (`CASPER_ADMIN_API_KEY`): setup, role edits, build, update,
//! self-test, learn, status and misses, for an operator console. Admin jobs
//! run one at a time on their own thread; queries run on one worker thread that
//! owns the router (its connections are not shared between threads).
//!
//! Connection secrets never cross the API: a source's url and options may only
//! name environment variables (`${CASPER_SOURCE_...}`) set on the machine, and
//! file sources must sit under the input directory.
//!
//! ```text
//! GET  /health
//! GET  /v1/describe                      read
//! POST /v1/query      {"request": {...}}  read
//! GET  /v1/admin/status                  admin
//! GET  /v1/admin/config                  admin
//! PUT  /v1/admin/config  {"kinds": [{"name","group","date","id"}], "filters", "measures", "derived", "bits", "bitmap"}
//! POST /v1/admin/setup   {"source": {"db": {"dialect","url","options"}} | {"files": [...]}, "tables", "bitmap"}
//! POST /v1/admin/build | /update | /selftest {"per_kind"} | /learn {"apply","min_weight","history"}
//! GET  /v1/admin/jobs/current
//! GET  /v1/admin/misses
//! ```

#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, SystemTime};

use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router as Http};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::dialect::{Dialect, Ty};
use super::router::Router;
use super::source::{self, Db};
use super::{Config, Source, build, learn, profile, selftest, serve};

const CONFIG_FILE: &str = "casper.json";
const MISS_LOG_BYTES: u64 = 8 << 20;

pub struct Settings {
    pub state: PathBuf,
    pub inputs: PathBuf,
    pub listen: SocketAddr,
    pub api_key: String,
    pub admin_api_key: String,
    pub secret_prefix: String,
    pub refresh_seconds: u64,
    pub threads: usize,
}

impl Settings {
    pub fn from_env() -> Result<Settings, String> {
        let env = |k: &str| std::env::var(k).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let production = env("ENVIRONMENT").is_none_or(|e| e != "development" && e != "test");
        let api_key = env("CASPER_API_KEY").ok_or("CASPER_API_KEY is required")?;
        let admin_api_key = env("CASPER_ADMIN_API_KEY").ok_or("CASPER_ADMIN_API_KEY is required")?;
        if api_key == admin_api_key {
            return Err("CASPER_API_KEY and CASPER_ADMIN_API_KEY must differ".into());
        }
        if production && (api_key.len() < 32 || admin_api_key.len() < 32) {
            return Err("CASPER_API_KEY and CASPER_ADMIN_API_KEY must be at least 32 characters".into());
        }
        let state = PathBuf::from(env("CASPER_STATE").unwrap_or_else(|| "/data".into()));
        let inputs = env("CASPER_INPUTS").map(PathBuf::from).unwrap_or_else(|| state.join("inputs"));
        let host = env("CASPER_HOST").unwrap_or_else(|| "0.0.0.0".into());
        let port = env("CASPER_PORT").unwrap_or_else(|| "8090".into());
        let listen = format!("{host}:{port}").parse().map_err(|e| format!("CASPER_HOST/CASPER_PORT: {e}"))?;
        let refresh_seconds = match env("CASPER_REFRESH_SECONDS") {
            Some(v) => v.parse().map_err(|_| "CASPER_REFRESH_SECONDS must be a whole number")?,
            None => 0,
        };
        let threads = match env("CASPER_THREADS") {
            Some(v) => v.parse().map_err(|_| "CASPER_THREADS must be a whole number")?,
            None => std::thread::available_parallelism().map_or(4, |n| n.get()),
        };
        Ok(Settings {
            state,
            inputs,
            listen,
            api_key,
            admin_api_key,
            secret_prefix: env("CASPER_SECRET_PREFIX").unwrap_or_else(|| "CASPER_SOURCE_".into()),
            refresh_seconds,
            threads,
        })
    }

    fn config_path(&self) -> PathBuf {
        self.state.join(CONFIG_FILE)
    }

    fn jobs_dir(&self) -> PathBuf {
        self.state.join("jobs")
    }
}

enum Ask {
    Describe,
    Query(Value),
}

struct Msg {
    ask: Ask,
    reply: oneshot::Sender<Result<Value, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Job {
    id: u64,
    kind: String,
    state: String,
    started_at: u64,
    finished_at: Option<u64>,
    result: Option<Value>,
    error: Option<String>,
}

struct App {
    s: Settings,
    asks: Mutex<mpsc::Sender<Msg>>,
    generation: Arc<AtomicU64>,
    job: Mutex<Option<Job>>,
    shutdown: AtomicBool,
    job_changed: Condvar,
}

type Shared = Arc<App>;

fn now() -> u64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

fn secs(t: Option<SystemTime>) -> Option<u64> {
    t.and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok()).map(|d| d.as_secs())
}

fn fail(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({"detail": detail.into()}))).into_response()
}

fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn authorize(headers: &HeaderMap, key: &str) -> Result<(), Response> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if same(token.as_bytes(), key.as_bytes()) { Ok(()) } else { Err(fail(StatusCode::UNAUTHORIZED, "invalid API key")) }
}

/// The query worker: owns the router, reopens it when the config or a job changes it.
fn worker(path: PathBuf, generation: Arc<AtomicU64>, rx: mpsc::Receiver<Msg>) {
    let mut router: Option<Router> = None;
    let mut opened: Option<(u64, Option<SystemTime>)> = None;
    let mut last_error = String::from("Casper is not set up");
    for msg in rx {
        let seen = (generation.load(Ordering::SeqCst), mtime(&path));
        if router.is_none() || opened != Some(seen) {
            router = match Config::load(&path).and_then(Router::open) {
                Ok(r) => Some(r),
                Err(e) => {
                    last_error = if path.exists() { e } else { "Casper is not set up".into() };
                    None
                }
            };
            opened = Some(seen);
        }
        let out = match (&mut router, msg.ask) {
            (None, _) => Err(last_error.clone()),
            (Some(r), Ask::Describe) => {
                r.refresh();
                Ok(serve::describe(&r.cfg, r.cube.as_ref()))
            }
            (Some(r), Ask::Query(q)) => {
                r.refresh();
                Ok(r.ask(&q))
            }
        };
        let _ = msg.reply.send(out);
    }
}

async fn ask(app: &App, ask: Ask) -> Result<Value, Response> {
    let (reply, rx) = oneshot::channel();
    let sent =
        app.asks.lock().map_err(|_| fail(StatusCode::INTERNAL_SERVER_ERROR, "worker lock"))?.send(Msg { ask, reply });
    if sent.is_err() {
        return Err(fail(StatusCode::SERVICE_UNAVAILABLE, "query worker stopped"));
    }
    match rx.await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(fail(StatusCode::CONFLICT, e)),
        Err(_) => Err(fail(StatusCode::SERVICE_UNAVAILABLE, "query worker stopped")),
    }
}

/// Start `kind` on its own thread unless a job is running.
fn start<F>(app: &Shared, kind: &str, work: F) -> Response
where
    F: FnOnce(&Settings) -> Result<Value, String> + Send + 'static,
{
    let job = {
        let Ok(mut current) = app.job.lock() else { return fail(StatusCode::INTERNAL_SERVER_ERROR, "job lock") };
        if app.shutdown.load(Ordering::Acquire) {
            return fail(StatusCode::SERVICE_UNAVAILABLE, "Casper is shutting down");
        }
        if let Some(j) = current.as_ref().filter(|j| j.state == "running") {
            return fail(StatusCode::CONFLICT, format!("{} job {} is running", j.kind, j.id));
        }
        let started =
            SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
        let job = Job {
            id: started,
            kind: kind.into(),
            state: "running".into(),
            started_at: now(),
            finished_at: None,
            result: None,
            error: None,
        };
        *current = Some(job.clone());
        job
    };
    let accepted = json!(job);
    let app = app.clone();
    std::thread::spawn(move || {
        let out = work(&app.s);
        let mut done = job;
        done.finished_at = Some(now());
        match out {
            Ok(v) => {
                done.state = "succeeded".into();
                done.result = Some(v);
            }
            Err(e) => {
                done.state = "failed".into();
                done.error = Some(e);
            }
        }
        let dir = app.s.jobs_dir();
        if std::fs::create_dir_all(&dir).is_ok()
            && let Ok(bytes) = serde_json::to_vec_pretty(&done)
        {
            let tmp = dir.join(format!("{}.json.tmp", done.kind));
            if std::fs::write(&tmp, bytes).is_ok() {
                let _ = std::fs::rename(&tmp, dir.join(format!("{}.json", done.kind)));
            }
        }
        app.generation.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut current) = app.job.lock() {
            *current = Some(done);
            app.job_changed.notify_all();
        }
    });
    (StatusCode::ACCEPTED, Json(accepted)).into_response()
}

fn running(app: &App) -> Option<Job> {
    app.job.lock().ok().and_then(|j| j.clone()).filter(|j| j.state == "running")
}

fn load(s: &Settings) -> Result<Config, String> {
    let path = s.config_path();
    if !path.exists() {
        return Err("Casper is not set up: run setup first".into());
    }
    Config::load(&path)
}

/// `${NAME}` references in a setting.
fn refs(s: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(i) = rest.find("${") {
        let end = rest[i..].find('}').ok_or("unclosed ${ in a connection setting")? + i;
        out.push(rest[i + 2..end].to_string());
        rest = &rest[end + 1..];
    }
    Ok(out)
}

fn is_ref(s: &str) -> bool {
    let t = s.trim();
    t.starts_with("${") && t.ends_with('}') && t.matches("${").count() == 1
}

/// Secrets only by reference to the machine's environment.
fn check_db(db: &Db, prefix: &str, inputs: &Path) -> Result<(), String> {
    let mut values: Vec<(&str, &str)> = vec![("url", db.url.as_str())];
    values.extend(db.options.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    for (key, value) in &values {
        for name in refs(value)? {
            let ok = name.starts_with(prefix)
                && name.len() > prefix.len()
                && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
            if !ok {
                return Err(format!("{key}: ${{{name}}} must name a {prefix}* environment variable"));
            }
        }
        let lowered = key.to_ascii_lowercase();
        if ["token", "password", "secret", "key"].iter().any(|w| lowered.contains(w)) && !is_ref(value) {
            return Err(format!("option {key} must be a ${{{prefix}...}} reference, not a literal"));
        }
    }
    let url = db.url.as_str();
    match db.dialect {
        Dialect::Sqlite | Dialect::Duckdb => {
            if !url.contains("${") {
                within(Path::new(url), inputs)?;
            }
        }
        Dialect::Oracle => {
            if let Some((cred, _)) = url.split_once('@')
                && let Some((_, password)) = cred.split_once('/')
                && !is_ref(password)
            {
                return Err(format!("the Oracle password must be a ${{{prefix}...}} reference"));
            }
        }
        Dialect::Mssql => {
            for part in url.split(';') {
                if let Some((k, v)) = part.split_once('=') {
                    let k = k.trim().to_ascii_lowercase();
                    if (k == "password" || k == "pwd") && !is_ref(v) {
                        return Err(format!("the SQL Server password must be a ${{{prefix}...}} reference"));
                    }
                }
            }
        }
        _ => {
            if let Some((_, after)) = url.split_once("://") {
                let authority = after.split(['/', '?']).next().unwrap_or("");
                if let Some((userinfo, _)) = authority.rsplit_once('@')
                    && let Some((_, password)) = userinfo.split_once(':')
                    && !is_ref(password)
                {
                    return Err(format!("the URL password must be a ${{{prefix}...}} reference"));
                }
            }
        }
    }
    Ok(())
}

fn within(path: &Path, root: &Path) -> Result<PathBuf, String> {
    let root = root.canonicalize().map_err(|e| format!("input directory {}: {e}", root.display()))?;
    let full = if path.is_absolute() { path.to_path_buf() } else { root.join(path) };
    let full = full.canonicalize().map_err(|e| format!("{}: {e}", path.display()))?;
    if full.starts_with(&root) { Ok(full) } else { Err(format!("{} is outside {}", path.display(), root.display())) }
}

/// The url without a literal password.
fn redact(url: &str) -> String {
    if let Some((scheme, after)) = url.split_once("://") {
        let end = after.find(['/', '?']).unwrap_or(after.len());
        let (authority, tail) = after.split_at(end);
        if let Some((userinfo, host)) = authority.rsplit_once('@')
            && let Some((user, password)) = userinfo.split_once(':')
            && !is_ref(password)
        {
            return format!("{scheme}://{user}:***@{host}{tail}");
        }
    }
    url.to_string()
}

fn source_summary(cfg: &Config) -> Value {
    match &cfg.source.db {
        Some(db) => json!({
            "type": "database",
            "dialect": db.dialect,
            "url": redact(&db.url),
            "options": db.options.iter().map(|(k, v)| (k.clone(), json!(if is_ref(v) || !k.to_ascii_lowercase().contains("token") { v.clone() } else { "***".into() }))).collect::<serde_json::Map<_, _>>(),
        }),
        None => json!({
            "type": "files",
            "tables": cfg.source.files.iter().map(|t| json!({"name": t.name, "paths": t.paths, "format": t.format})).collect::<Vec<_>>(),
        }),
    }
}

fn roles(cfg: &Config) -> Value {
    json!({
        "kinds": cfg.kinds,
        "filters": cfg.filters,
        "measures": cfg.measures,
        "derived": cfg.derived,
        "bits": cfg.bits,
        "bitmap": cfg.bitmap,
        "joins": cfg.joins,
        "tables": cfg.tables,
        "notes": cfg.notes,
    })
}

fn selftest_summary(state: &Path) -> Value {
    let Ok(text) = std::fs::read_to_string(state.join("selftest.json")) else { return Value::Null };
    let v: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    let shapes = v["shapes"].as_object();
    let total = shapes.map_or(0, |m| m.len());
    let trusted = shapes.map_or(0, |m| m.values().filter(|s| s["wrong"].as_u64().unwrap_or(0) == 0).count());
    json!({
        "ran_at": secs(mtime(&state.join("selftest.json"))),
        "asked": v["asked"], "from_cube": v["from_cube"], "right": v["right"], "wrong": v["wrong"],
        "source_errors": v["source_errors"], "cube_ms_median": v["cube_ms_median"], "source_ms_median": v["source_ms_median"],
        "shapes": total, "trusted_shapes": trusted,
        "failures": v["failures"].as_array().map(|f| f.iter().take(5).cloned().collect::<Vec<_>>()).unwrap_or_default(),
    })
}

fn last_jobs(s: &Settings) -> Value {
    let mut out = serde_json::Map::new();
    if let Ok(entries) = std::fs::read_dir(s.jobs_dir()) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().and_then(|x| x.to_str()) != Some("json") {
                continue;
            }
            if let Ok(job) = std::fs::read(&p)
                .map_err(|e| e.to_string())
                .and_then(|b| serde_json::from_slice::<Value>(&b).map_err(|e| e.to_string()))
            {
                let kind = job["kind"].as_str().unwrap_or("?").to_string();
                out.insert(kind, job);
            }
        }
    }
    Value::Object(out)
}

/// The tail of the request log, newest last.
fn log_tail(state: &Path) -> Vec<Value> {
    let Ok(mut f) = std::fs::File::open(state.join("requests.jsonl")) else { return Vec::new() };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(MISS_LOG_BYTES);
    if f.seek(SeekFrom::Start(start)).is_err() {
        return Vec::new();
    }
    let mut text = String::new();
    if f.read_to_string(&mut text).is_err() {
        return Vec::new();
    }
    let mut lines = text.lines();
    if start > 0 {
        lines.next();
    }
    lines.filter_map(|l| serde_json::from_str(l).ok()).collect()
}

fn from_cube(source: &str) -> bool {
    matches!(source, "cube" | "cube+edges" | "bitmap")
}

fn request_summary(entries: &[Value]) -> Value {
    let agent: Vec<&Value> = entries.iter().filter(|e| e["origin"] == "agent").collect();
    let mut by_source: BTreeMap<String, u64> = BTreeMap::new();
    for e in &agent {
        *by_source.entry(e["source"].as_str().unwrap_or("?").to_string()).or_default() += 1;
    }
    let hits = agent.iter().filter(|e| from_cube(e["source"].as_str().unwrap_or(""))).count();
    json!({"agent_requests": agent.len(), "from_cube": hits, "by_source": by_source,
           "last_at": agent.last().map(|e| e["at"].clone())})
}

async fn health(State(app): State<Shared>) -> Json<Value> {
    let configured = app.s.config_path().exists();
    let cube = load(&app.s).map(|c| c.cube_file().exists()).unwrap_or(false);
    Json(json!({"status": "ok", "configured": configured, "cube": cube}))
}

async fn describe(State(app): State<Shared>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&headers, &app.s.api_key) {
        return r;
    }
    match ask(&app, Ask::Describe).await {
        Ok(v) => Json(v).into_response(),
        Err(r) => r,
    }
}

async fn query(State(app): State<Shared>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    if let Err(r) = authorize(&headers, &app.s.api_key) {
        return r;
    }
    let request = match body.get("request") {
        Some(r) if r.is_object() => r.clone(),
        Some(_) => return fail(StatusCode::UNPROCESSABLE_ENTITY, "request must be a JSON object"),
        None if body.is_object() => body,
        None => return fail(StatusCode::UNPROCESSABLE_ENTITY, "request must be a JSON object"),
    };
    match ask(&app, Ask::Query(request)).await {
        Ok(v) => Json(v).into_response(),
        Err(r) => r,
    }
}

async fn status(State(app): State<Shared>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    let s = &app.s;
    let current = app.job.lock().ok().and_then(|j| j.clone());
    let mut out = json!({"configured": false, "job": current, "last": last_jobs(s),
                         "refresh_seconds": s.refresh_seconds, "secret_prefix": s.secret_prefix});
    let cfg = match load(s) {
        Ok(cfg) => cfg,
        Err(e) => {
            if s.config_path().exists() {
                out["error"] = json!(e);
            }
            return Json(out).into_response();
        }
    };
    let cube_file = cfg.cube_file();
    let cube_at = mtime(&cube_file);
    let config_at = mtime(&s.config_path());
    out["configured"] = json!(true);
    out["source"] = source_summary(&cfg);
    out["roles"] = roles(&cfg);
    out["cube"] = json!({
        "built": cube_at.is_some(),
        "built_at": secs(cube_at),
        "bytes": std::fs::metadata(&cube_file).map(|m| m.len()).ok(),
        "stale": matches!((config_at, cube_at), (Some(c), Some(b)) if c > b),
    });
    out["config_saved_at"] = json!(secs(config_at));
    out["selftest"] = selftest_summary(&cfg.state_dir());
    out["requests"] = request_summary(&log_tail(&cfg.state_dir()));
    Json(out).into_response()
}

async fn config_get(State(app): State<Shared>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    match load(&app.s) {
        Ok(cfg) => Json(json!({"source": source_summary(&cfg), "roles": roles(&cfg)})).into_response(),
        Err(e) => fail(StatusCode::CONFLICT, e),
    }
}

#[derive(Deserialize)]
struct KindEdit {
    name: String,
    group: Option<String>,
    date: Option<String>,
    id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleEdit {
    kinds: Option<Vec<KindEdit>>,
    filters: Option<Vec<String>>,
    measures: Option<Vec<String>>,
    derived: Option<Vec<String>>,
    #[serde(default, deserialize_with = "serde_with_none::deserialize")]
    bits: Option<Option<String>>,
    bitmap: Option<bool>,
}

/// `"bits": null` clears the field; leaving it out keeps it.
mod serde_with_none {
    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<String>>, D::Error> {
        Ok(Some(Option::<String>::deserialize(d)?))
    }
}

fn column_ty(cfg: &Config, name: &str) -> Option<Ty> {
    cfg.kinds.iter().find_map(|k| cfg.column(&k.table, name).map(|c| c.ty))
}

fn numeric(ty: Ty) -> bool {
    matches!(ty, Ty::Int | Ty::Float)
}

/// Apply role edits to the profiled config; columns must exist with a fitting type.
fn apply_roles(cfg: &mut Config, edit: RoleEdit) -> Result<(), String> {
    if let Some(kinds) = edit.kinds {
        for k in kinds {
            let table = cfg.kind(&k.name).ok_or(format!("unknown kind {}", k.name))?.table.clone();
            let check = |role: &str, col: &Option<String>, fits: &dyn Fn(Ty) -> bool| -> Result<(), String> {
                let Some(c) = col else { return Ok(()) };
                let column =
                    cfg.column(&table, c).ok_or(format!("{}: {role} {c} is not a column of {table}", k.name))?;
                if fits(column.ty) { Ok(()) } else { Err(format!("{}: {role} {c} has type {:?}", k.name, column.ty)) }
            };
            check("group", &k.group, &|t| t != Ty::Other)?;
            check("date", &k.date, &|t| t == Ty::Time)?;
            check("id", &k.id, &|t| t == Ty::Int)?;
            let kind = cfg.kinds.iter_mut().find(|x| x.name == k.name).expect("checked above");
            kind.group = k.group;
            kind.date = k.date;
            kind.id = k.id;
        }
    }
    if let Some(filters) = edit.filters {
        for f in &filters {
            let ty = column_ty(cfg, f).ok_or(format!("filter {f} is not a column"))?;
            if !matches!(ty, Ty::Text | Ty::Bool | Ty::Int) {
                return Err(format!("filter {f} has type {ty:?}"));
            }
        }
        cfg.filters = dedup(filters);
    }
    if let Some(measures) = edit.measures {
        for m in &measures {
            let ty = column_ty(cfg, m).ok_or(format!("measure {m} is not a column"))?;
            if !numeric(ty) {
                return Err(format!("measure {m} has type {ty:?}"));
            }
        }
        cfg.measures = dedup(measures);
        let keep = cfg.measures.clone();
        cfg.ranges.retain(|r| keep.contains(&r.field));
    }
    if let Some(derived) = edit.derived {
        for d in &derived {
            let (a, b) = d.split_once('/').ok_or(format!("derived {d} must be a/b"))?;
            for side in [a, b] {
                if !column_ty(cfg, side).is_some_and(numeric) {
                    return Err(format!("derived {d}: {side} is not a numeric column"));
                }
            }
        }
        cfg.derived = dedup(derived);
    }
    if let Some(bits) = edit.bits {
        if let Some(b) = &bits {
            let ty = column_ty(cfg, b).ok_or(format!("distinct field {b} is not a column"))?;
            if !matches!(ty, Ty::Text | Ty::Int) {
                return Err(format!("distinct field {b} has type {ty:?}"));
            }
        }
        cfg.bits = bits;
    }
    if let Some(bitmap) = edit.bitmap {
        cfg.bitmap = bitmap;
    }
    Ok(())
}

fn dedup(items: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for i in items {
        if !out.contains(&i) {
            out.push(i);
        }
    }
    out
}

async fn config_put(State(app): State<Shared>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    let edit: RoleEdit = match serde_json::from_slice(&body) {
        Ok(e) => e,
        Err(e) => return fail(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
    };
    if let Some(j) = running(&app) {
        return fail(StatusCode::CONFLICT, format!("{} job {} is running", j.kind, j.id));
    }
    let mut cfg = match load(&app.s) {
        Ok(c) => c,
        Err(e) => return fail(StatusCode::CONFLICT, e),
    };
    if let Err(e) = apply_roles(&mut cfg, edit) {
        return fail(StatusCode::UNPROCESSABLE_ENTITY, e);
    }
    let path = app.s.config_path();
    let tmp = path.with_extension("json.tmp");
    if let Err(e) = cfg.save(&tmp).and_then(|_| std::fs::rename(&tmp, &path).map_err(|e| e.to_string())) {
        return fail(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    app.generation.fetch_add(1, Ordering::SeqCst);
    Json(json!({"source": source_summary(&cfg), "roles": roles(&cfg), "rebuild_required": true})).into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceIn {
    db: Option<Db>,
    files: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupIn {
    source: SourceIn,
    tables: Option<Vec<String>>,
    bitmap: Option<bool>,
}

async fn setup(State(app): State<Shared>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    let input: SetupIn = match serde_json::from_slice(&body) {
        Ok(i) => i,
        Err(e) => return fail(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
    };
    let source = match (input.source.db, input.source.files) {
        (Some(db), None) => {
            if let Err(e) = check_db(&db, &app.s.secret_prefix, &app.s.inputs) {
                return fail(StatusCode::UNPROCESSABLE_ENTITY, e);
            }
            Source { db: Some(db), files: Vec::new() }
        }
        (None, Some(files)) if !files.is_empty() => {
            let mut paths = Vec::new();
            for f in &files {
                match within(Path::new(f), &app.s.inputs) {
                    Ok(p) => paths.push(p.to_string_lossy().to_string()),
                    Err(e) => return fail(StatusCode::UNPROCESSABLE_ENTITY, e),
                }
            }
            profile::files_source(&paths)
        }
        _ => return fail(StatusCode::UNPROCESSABLE_ENTITY, "give source.db or source.files"),
    };
    let bitmap = input.bitmap.unwrap_or(true);
    let only = input.tables;
    start(&app, "setup", move |s| {
        std::fs::create_dir_all(&s.state).map_err(|e| e.to_string())?;
        let state = s.state.to_string_lossy().to_string();
        let (mut cfg, profiles) = profile::setup(source, &state, only.as_deref(), s.threads)?;
        cfg.bitmap = bitmap;
        cfg.save(&s.config_path())?;
        let _ = std::fs::remove_file(cfg.state_dir().join("selftest.json"));
        Ok(json!({"kinds": cfg.kinds, "filters": cfg.filters, "bits": cfg.bits, "measures": cfg.measures,
                  "joins": cfg.joins, "bitmap": cfg.bitmap,
                  "tables": profiles.iter().map(|p| json!({"table": p.name, "rows": p.rows})).collect::<Vec<_>>(),
                  "notes": cfg.notes}))
    })
}

fn admin_job<F>(app: &Shared, headers: &HeaderMap, kind: &str, work: F) -> Response
where
    F: FnOnce(&Settings) -> Result<Value, String> + Send + 'static,
{
    if let Err(r) = authorize(headers, &app.s.admin_api_key) {
        return r;
    }
    if let Err(e) = load(&app.s) {
        return fail(StatusCode::CONFLICT, e);
    }
    start(app, kind, work)
}

fn run_build(s: &Settings) -> Result<Value, String> {
    let cfg = load(s)?;
    let (_, r) = build::build(&cfg, s.threads)?;
    Ok(json!(r))
}

fn run_update(s: &Settings) -> Result<Value, String> {
    let cfg = load(s)?;
    let ingested = if cfg.is_files() { build::ingest_files(&cfg, s.threads, true)? } else { Vec::new() };
    Ok(
        json!({"ingested": ingested.iter().map(|i| i.rows_added).sum::<u64>(), "update": build::update(&cfg, s.threads)?}),
    )
}

async fn build_route(State(app): State<Shared>, headers: HeaderMap) -> Response {
    admin_job(&app, &headers, "build", run_build)
}

async fn update_route(State(app): State<Shared>, headers: HeaderMap) -> Response {
    admin_job(&app, &headers, "update", run_update)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SelftestIn {
    per_kind: Option<usize>,
}

async fn selftest_route(State(app): State<Shared>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    let input: SelftestIn = if body.is_empty() {
        SelftestIn::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(i) => i,
            Err(e) => return fail(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
        }
    };
    let per_kind = input.per_kind.unwrap_or(200).clamp(1, 2000);
    admin_job(&app, &headers, "selftest", move |s| {
        let mut router = Router::open(load(s)?)?;
        router.origin = "selftest".into();
        let cube = router.cube.as_ref().ok_or("build the cube first")?;
        let reqs = selftest::generate(cube, per_kind);
        let r = selftest::run(&mut router, &reqs)?;
        let mut v = json!(r);
        v["failures"] = json!(r.failures.iter().take(5).collect::<Vec<_>>());
        if let Some(shapes) = v["shapes"].as_object() {
            v["trusted_shapes"] = json!(shapes.values().filter(|s| s["wrong"].as_u64().unwrap_or(0) == 0).count());
        }
        Ok(v)
    })
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct LearnIn {
    apply: Option<bool>,
    min_weight: Option<f64>,
    history: Option<bool>,
}

async fn learn_route(State(app): State<Shared>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    let input: LearnIn = if body.is_empty() {
        LearnIn::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(i) => i,
            Err(e) => return fail(StatusCode::UNPROCESSABLE_ENTITY, e.to_string()),
        }
    };
    admin_job(&app, &headers, "learn", move |s| {
        let cfg = load(s)?;
        let mut conn = match (&cfg.source.db, input.history.unwrap_or(true)) {
            (Some(db), true) => Some(source::connect(db)?),
            _ => None,
        };
        let mut report = learn::suggest(&cfg, conn.as_mut().map(|c| c.as_mut() as &mut dyn source::Conn));
        if input.apply.unwrap_or(false) {
            let mut router = Router::open(cfg)?;
            let new = learn::apply(&mut router, &mut report, input.min_weight.unwrap_or(2.0))?;
            if !report.applied.is_empty() {
                new.save(&s.config_path())?;
                let (_, b) = build::build(&new, s.threads)?;
                return Ok(json!({"learn": report, "build": b}));
            }
        }
        Ok(json!({"learn": report}))
    })
}

async fn job_current(State(app): State<Shared>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    Json(json!({"job": app.job.lock().ok().and_then(|j| j.clone())})).into_response()
}

async fn misses(State(app): State<Shared>, headers: HeaderMap) -> Response {
    if let Err(r) = authorize(&headers, &app.s.admin_api_key) {
        return r;
    }
    let entries = log_tail(&app.s.state);
    #[derive(Default)]
    struct Miss {
        count: u64,
        sources: BTreeMap<String, u64>,
        reason: Option<String>,
        example: Value,
        last_at: Value,
    }
    let mut by_shape: BTreeMap<String, Miss> = BTreeMap::new();
    for e in entries.iter().filter(|e| e["origin"] == "agent") {
        let source = e["source"].as_str().unwrap_or("?");
        if from_cube(source) {
            continue;
        }
        let m = by_shape.entry(e["shape"].as_str().unwrap_or("?").to_string()).or_default();
        m.count += 1;
        *m.sources.entry(source.to_string()).or_default() += 1;
        if let Some(r) = e["reason"].as_str() {
            m.reason = Some(r.to_string());
        }
        m.example = e["q"].clone();
        m.last_at = e["at"].clone();
    }
    let mut rows: Vec<(String, Miss)> = by_shape.into_iter().collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.1.count));
    let out: Vec<Value> = rows
        .into_iter()
        .take(25)
        .map(|(shape, m)| {
            json!({"shape": shape, "count": m.count, "sources": m.sources, "reason": m.reason,
                                  "example": m.example, "last_at": m.last_at})
        })
        .collect();
    Json(json!({"summary": request_summary(&entries), "misses": out})).into_response()
}

/// Keep the cube current: an `update` job every `refresh_seconds` when idle.
fn refresher(app: Shared) {
    let every = Duration::from_secs(app.s.refresh_seconds.max(5));
    loop {
        let current = app.job.lock().expect("Casper job lock");
        let (current, _) = app
            .job_changed
            .wait_timeout_while(current, every, |_| !app.shutdown.load(Ordering::Acquire))
            .expect("Casper job lock");
        drop(current);
        if app.shutdown.load(Ordering::Acquire) {
            return;
        }
        let ready = load(&app.s).map(|c| c.cube_file().exists()).unwrap_or(false);
        if ready && running(&app).is_none() {
            let _ = start(&app, "update", run_update);
        }
    }
}

fn routes(app: Shared) -> Http {
    Http::new()
        .route("/health", get(health))
        .route("/v1/describe", get(describe))
        .route("/v1/query", post(query))
        .route("/v1/admin/status", get(status))
        .route("/v1/admin/config", get(config_get).put(config_put))
        .route("/v1/admin/setup", post(setup))
        .route("/v1/admin/build", post(build_route))
        .route("/v1/admin/update", post(update_route))
        .route("/v1/admin/selftest", post(selftest_route))
        .route("/v1/admin/learn", post(learn_route))
        .route("/v1/admin/jobs/current", get(job_current))
        .route("/v1/admin/misses", get(misses))
        .layer(DefaultBodyLimit::max(1 << 20))
        .with_state(app)
}

fn app(s: Settings) -> Shared {
    let (tx, rx) = mpsc::channel();
    let generation = Arc::new(AtomicU64::new(0));
    let path = s.config_path();
    let g = generation.clone();
    std::thread::spawn(move || worker(path, g, rx));
    Arc::new(App {
        s,
        asks: Mutex::new(tx),
        generation,
        job: Mutex::new(None),
        shutdown: AtomicBool::new(false),
        job_changed: Condvar::new(),
    })
}

async fn serve_http(listener: tokio::net::TcpListener, app: Shared) -> Result<(), String> {
    #[cfg(unix)]
    let shutdown = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).map_err(|err| err.to_string())?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(|err| err.to_string())?;
        async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        }
    };
    #[cfg(not(unix))]
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    if app.s.refresh_seconds > 0 {
        let scheduled = app.clone();
        std::thread::spawn(move || refresher(scheduled));
    }
    eprintln!(
        "{}",
        json!({"event": "listening", "addr": listener.local_addr().map_err(|err| err.to_string())?.to_string()})
    );
    let signal_app = app.clone();
    let result = axum::serve(listener, routes(app.clone()))
        .with_graceful_shutdown(async move {
            shutdown.await;
            close_job_admission(&signal_app);
        })
        .await;
    close_job_admission(&app);
    wait_for_job(&app)?;
    result.map_err(|err| err.to_string())
}

fn close_job_admission(app: &App) {
    // Synchronize the cutoff with start(), including the scheduler thread.
    let _current = app.job.lock().expect("Casper job lock");
    app.shutdown.store(true, Ordering::Release);
    app.job_changed.notify_all();
}

fn wait_for_job(app: &App) -> Result<(), String> {
    let current = app.job.lock().map_err(|_| "Casper job lock")?;
    drop(
        app.job_changed
            .wait_while(current, |job| job.as_ref().is_some_and(|job| job.state == "running"))
            .map_err(|_| "Casper job lock")?,
    );
    Ok(())
}

/// Stop accepting requests on termination and finish the accepted job before exiting.
pub fn run() -> Result<Value, String> {
    let s = Settings::from_env()?;
    std::fs::create_dir_all(&s.state).map_err(|e| format!("{}: {e}", s.state.display()))?;
    let listen = s.listen;
    let app = app(s);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen).await.map_err(|e| format!("bind {listen}: {e}"))?;
        serve_http(listener, app).await
    })?;
    Ok(json!({"done": true}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn db(dialect: Dialect, url: &str, options: &[(&str, &str)]) -> Db {
        Db {
            dialect,
            url: url.into(),
            options: options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>(),
        }
    }

    #[test]
    fn secrets_must_be_references() {
        let inputs = std::env::temp_dir();
        let ok = db(Dialect::Postgres, "postgresql://reader:${CASPER_SOURCE_PG_PASSWORD}@db:5432/erp", &[]);
        assert!(check_db(&ok, "CASPER_SOURCE_", &inputs).is_ok());
        let literal = db(Dialect::Postgres, "postgresql://reader:hunter2@db:5432/erp", &[]);
        assert!(check_db(&literal, "CASPER_SOURCE_", &inputs).is_err());
        let foreign = db(Dialect::Postgres, "postgresql://reader:${LEVIATHAN_API_KEY}@db/erp", &[]);
        assert!(check_db(&foreign, "CASPER_SOURCE_", &inputs).is_err());
        let token = db(Dialect::Snowflake, "https://acct.snowflakecomputing.com", &[("token", "abc")]);
        assert!(check_db(&token, "CASPER_SOURCE_", &inputs).is_err());
        let mssql = db(Dialect::Mssql, "server=tcp:db,1433;user=r;password=x", &[]);
        assert!(check_db(&mssql, "CASPER_SOURCE_", &inputs).is_err());
    }

    #[test]
    fn redacts_literal_passwords() {
        assert_eq!(redact("postgresql://u:pw@h:5432/d"), "postgresql://u:***@h:5432/d");
        assert_eq!(redact("postgresql://u:${CASPER_SOURCE_X}@h/d"), "postgresql://u:${CASPER_SOURCE_X}@h/d");
    }

    #[test]
    fn shutdown_rejects_new_jobs_and_waits_for_the_original_receipt() {
        let state = tempfile::tempdir().unwrap();
        let app = app(Settings {
            state: state.path().to_path_buf(),
            inputs: state.path().join("inputs"),
            listen: "127.0.0.1:0".parse().unwrap(),
            api_key: "read-only-fixture".into(),
            admin_api_key: "admin-fixture".into(),
            secret_prefix: "CASPER_SOURCE_".into(),
            refresh_seconds: 0,
            threads: 1,
        });
        let (release, running) = mpsc::channel();
        assert_eq!(
            start(&app, "update", move |_| {
                running.recv().map_err(|err| err.to_string())?;
                Ok(json!({"fixture": true}))
            })
            .status(),
            StatusCode::ACCEPTED
        );
        close_job_admission(&app);
        assert_eq!(start(&app, "build", |_| unreachable!()).status(), StatusCode::SERVICE_UNAVAILABLE);

        let (done, terminal) = mpsc::channel();
        let waiter = app.clone();
        let thread = std::thread::spawn(move || done.send(wait_for_job(&waiter)).unwrap());
        assert!(matches!(terminal.recv_timeout(Duration::from_millis(30)), Err(mpsc::RecvTimeoutError::Timeout)));
        release.send(()).unwrap();
        terminal.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
        thread.join().unwrap();
        let receipt = std::fs::read(state.path().join("jobs/update.json")).unwrap();
        let job: Value = serde_json::from_slice(&receipt).unwrap();
        assert_eq!(job["state"], "succeeded");
    }

    #[test]
    fn constant_time_compare() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"abc", b"ab"));
    }
}
