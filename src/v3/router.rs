//! One entry point for every request: the cube when it holds the answer,
//! the cube plus the range edges read from the source, a record lookup, or
//! the source itself. Every request is logged with where it was answered and,
//! when the cube could not, why (workload learning reads this).

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Instant, SystemTime};

use serde_json::{Value, json};

use super::bitmap::Index;
use super::request::Req;
use super::source::{self, Conn};
use super::store::scan::{self, Stores, View};
use super::{Config, mirror, sqlgen};
use crate::cube::Cube;

/// Self-test results: request shapes the cube got wrong are not served from it.
pub fn trusted_shapes(cfg: &Config) -> HashMap<String, bool> {
    let path = cfg.state_dir().join("selftest.json");
    let Ok(text) = std::fs::read_to_string(path) else { return HashMap::new() };
    let v: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    v["shapes"]
        .as_object()
        .map(|m| m.iter().map(|(k, s)| (k.clone(), s["wrong"].as_u64().unwrap_or(0) == 0)).collect())
        .unwrap_or_default()
}

pub struct Router {
    pub cfg: Config,
    pub cube: Option<Cube>,
    cube_mtime: Option<SystemTime>,
    conn: Option<Box<dyn Conn>>,
    st: Option<Stores>,
    /// The bitmap search and the rows it reads (the store, or the mirror); None
    /// when there is none (opened at most once per cube).
    ix: Option<Option<(Index, Option<Stores>)>>,
    pub trusted: HashMap<String, bool>,
    log: Option<std::fs::File>,
    /// Requests come from (written to the log): "agent", "selftest", "llm".
    pub origin: String,
}

fn mtime(p: &PathBuf) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

impl Router {
    pub fn open(cfg: Config) -> Result<Router, String> {
        let file = cfg.cube_file();
        let cube = Cube::load(&file).ok();
        let trusted = trusted_shapes(&cfg);
        std::fs::create_dir_all(cfg.state_dir()).map_err(|e| e.to_string())?;
        let log =
            std::fs::OpenOptions::new().create(true).append(true).open(cfg.state_dir().join("requests.jsonl")).ok();
        Ok(Router {
            cube_mtime: mtime(&file),
            cube,
            conn: None,
            st: None,
            ix: None,
            trusted,
            log,
            origin: "agent".into(),
            cfg,
        })
    }

    /// Pick up a cube rewritten by `casper watch`.
    pub fn refresh(&mut self) {
        let file = self.cfg.cube_file();
        let now = mtime(&file);
        if now != self.cube_mtime {
            if let Ok(c) = Cube::load(&file) {
                self.cube = Some(c);
            }
            self.cube_mtime = now;
            // Files may have grown too, and the bitmap search changed with the cube.
            self.st = None;
            self.ix = None;
        }
    }

    /// The bitmap search's answer: the store's (or mirror's) rows the bitmaps
    /// leave, scanned exactly. None when it does not narrow the request.
    fn bitmap(&mut self, r: &Req) -> Option<Value> {
        if !self.cfg.bitmap {
            return None;
        }
        if self.ix.is_none() {
            let opened = Index::open(&self.cfg).ok().and_then(|ix| {
                if self.cfg.is_files() {
                    Some((ix, None))
                } else {
                    mirror::stores(&self.cfg).ok().map(|m| (ix, Some(m)))
                }
            });
            self.ix = Some(opened);
        }
        if !self.cfg.is_files() && self.ix.as_ref().is_some_and(|x| x.is_some()) {
            // The mirror keeps days, not times: finer `until`s go to the database.
            if r.until.as_deref().is_some_and(|u| u.len() > 10) {
                return None;
            }
        }
        let cfg = self.cfg.clone();
        if self.cfg.is_files() {
            self.stores().ok()?;
        }
        let (ix, mirror) = self.ix.as_ref()?.as_ref()?;
        let st = match mirror {
            Some(m) => m,
            None => self.st.as_ref()?,
        };
        let v = View::new(&cfg, st, &r.kind).ok()?;
        if !scan::covers(&v, r) {
            return None;
        }
        let rows = ix.candidates(&v, r)?;
        let mut out = scan::answer_in(&cfg, st, r, Some(&rows)).ok()?;
        out["rows_read"] = json!(rows.len());
        Some(out)
    }

    fn conn(&mut self) -> Result<&mut Box<dyn Conn>, String> {
        if self.conn.is_none() {
            let db = self.cfg.source.db.as_ref().ok_or("no database configured")?;
            self.conn = Some(source::connect(db)?);
        }
        Ok(self.conn.as_mut().unwrap())
    }

    fn stores(&mut self) -> Result<&Stores, String> {
        if self.st.is_none() {
            self.st = Some(Stores::open(&self.cfg)?);
        }
        Ok(self.st.as_ref().unwrap())
    }

    fn source_name(&self) -> &'static str {
        match &self.cfg.source.db {
            Some(db) => db.dialect.name(),
            None => "files",
        }
    }

    /// The exact answer from the source.
    pub fn exact(&mut self, r: &Req) -> Result<Value, String> {
        if self.cfg.is_files() {
            let cfg = self.cfg.clone();
            let st = self.stores()?;
            scan::answer(&cfg, st, r)
        } else {
            let cfg = self.cfg.clone();
            let conn = self.conn()?;
            let out = sqlgen::answer(&cfg, conn.as_mut(), r);
            if out.is_err() {
                // A broken connection is reopened next time.
                self.conn = None;
            }
            out
        }
    }

    fn edges(&mut self, r: &Req, partial: &Value) -> Result<Value, String> {
        let cube = self.cube.as_ref().ok_or("no cube")?;
        let measures = cube.schema.measures.clone();
        let field = partial["field"].as_str().ok_or("partial answer without a field")?.to_string();
        let bound = |x: &Value, inc: &Value| x.as_f64().map(|v| (v, inc.as_bool().unwrap_or(true)));
        let edges: Vec<_> = partial["edges"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|e| (bound(&e["lo"], &e["lo_incl"]), bound(&e["hi"], &e["hi_incl"])))
            .collect();
        let cfg = self.cfg.clone();
        let edge = if cfg.is_files() {
            scan::cell(&cfg, self.stores()?, r, &measures, &field, &edges)?
        } else {
            sqlgen::cell(&cfg, self.conn()?.as_mut(), r, &measures, &field, &edges)?
        };
        let p = &partial["cell"];
        // No whole buckets: the cube's part is an empty cell (no per-measure arrays).
        let m = measures.len();
        let add = |k: &str, f: fn(f64, f64) -> f64, empty: f64| -> Value {
            let a = p[k].as_array().cloned().unwrap_or_default();
            let b = edge[k].as_array().cloned().unwrap_or_default();
            let at = |v: &[Value], i: usize| v.get(i).and_then(Value::as_f64).unwrap_or(empty);
            Value::Array(
                (0..m)
                    .map(|i| {
                        let v = f(at(&a, i), at(&b, i));
                        if v.is_finite() { json!(v) } else { Value::Null }
                    })
                    .collect(),
            )
        };
        let ints = |v: &Value| {
            v.as_array().map(|a| a.iter().map(|x| x.as_u64().unwrap_or(0)).collect::<Vec<_>>()).unwrap_or_default()
        };
        let (ha, hb) = (ints(&p["has"]), ints(&edge["has"]));
        let has: Vec<u64> = (0..m).map(|i| ha.get(i).copied().unwrap_or(0) + hb.get(i).copied().unwrap_or(0)).collect();
        let merged = json!({
            "n": p["n"].as_u64().unwrap_or(0) + edge["n"].as_u64().unwrap_or(0),
            "sum": add("sum", |a, b| a + b, 0.0),
            "min": add("min", f64::min, f64::INFINITY),
            "max": add("max", f64::max, f64::NEG_INFINITY),
            "has": has,
        });
        Ok(merged)
    }

    /// Requests may name the group column itself: `where` one value of it is
    /// `group`, `>=`/`<=` on it is `groups_between`, `by` it is `by: group`.
    fn normalize(&self, q: &Value) -> Value {
        let Some(k) = q["kind"].as_str().and_then(|n| self.cfg.kind(n)) else { return q.clone() };
        let Some(g) = k.group.as_deref() else { return q.clone() };
        let mut q = q.clone();
        if q["group"].is_null()
            && let Some(w) = q["where"].as_object_mut()
            && let Some(v) = w.get(g).cloned()
        {
            let one = match &v {
                Value::Array(a) if a.len() == 1 => Some(a[0].clone()),
                Value::Array(_) => None,
                other => Some(other.clone()),
            };
            if let Some(one) = one {
                w.remove(g);
                q["group"] = Value::String(one.as_str().map(String::from).unwrap_or_else(|| one.to_string()));
            }
        }
        if let Some(nums) = q["numeric"].as_array().cloned() {
            let (mut lo, mut hi, mut rest) = (None, None, Vec::new());
            for c in nums {
                match c.as_str().and_then(super::request::parse_cmp) {
                    Some((f, op, x)) if f == g && op == ">=" => lo = Some(x),
                    Some((f, op, x)) if f == g && op == "<=" => hi = Some(x),
                    _ => rest.push(c),
                }
            }
            if (lo.is_some() || hi.is_some()) && q["groups_between"].is_null() {
                q["groups_between"] = json!([lo.unwrap_or(f64::MIN), hi.unwrap_or(f64::MAX)]);
                q["numeric"] = Value::Array(rest);
            }
        }
        if q["by"].as_str() == Some(g) {
            q["by"] = "group".into();
        }
        q
    }

    /// Answer a request (JSON in the request format).
    pub fn ask(&mut self, q: &Value) -> Value {
        let started = Instant::now();
        let r = match Req::parse(q) {
            Ok(r) => r,
            Err(e) => return json!({"error": e}),
        };
        let shape = r.shape();
        let mut reason: Option<String> = None;
        let mut out: Option<(Value, &str)> = None;
        if r.lookup.is_none() && self.trusted.get(&shape).copied() != Some(false) {
            if let Some(cube) = &self.cube {
                let nq = self.normalize(q);
                let q = &nq;
                let a = cube.answer(q);
                match &a["covered"] {
                    Value::Bool(true) => out = Some((a, "cube")),
                    Value::String(s) if s == "partial" && r.metric != "distinct" => match self.edges(&r, &a) {
                        Ok(cell) => {
                            let cube = self.cube.as_ref().unwrap();
                            match cube.metric_of(&cell, q) {
                                Ok(v) => {
                                    out = Some((json!({"covered": true, "value": v, "count": cell["n"]}), "cube+edges"))
                                }
                                Err(e) => reason = Some(e),
                            }
                        }
                        Err(e) => reason = Some(format!("edges: {e}")),
                    },
                    _ => reason = a["reason"].as_str().map(String::from).or(Some("partial distinct".into())),
                }
            } else {
                reason = Some("no cube yet".into());
            }
        } else if r.lookup.is_none() {
            reason = Some("shape failed self-test".into());
        }
        if out.is_none()
            && r.lookup.is_none()
            && let Some(v) = self.bitmap(&r)
        {
            out = Some((v, "bitmap"));
        }
        let (mut v, source) = match out {
            Some(x) => x,
            None => match self.exact(&r) {
                Ok(v) => (v, self.source_name()),
                Err(e) => (json!({"error": e}), "error"),
            },
        };
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        v["source"] = source.into();
        v["ms"] = json!((ms * 1000.0).round() / 1000.0);
        if let Some(log) = &mut self.log {
            let at = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
            let mut line = json!({"at": at, "origin": self.origin, "q": q, "shape": shape, "source": source,
                                  "reason": reason, "ms": v["ms"]})
            .to_string();
            line.push('\n');
            // One write per request (the file is not buffered: lines must not be lost or interleaved).
            let _ = log.write_all(line.as_bytes());
        }
        v
    }
}
