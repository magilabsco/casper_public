//! Self-test: requests generated from the cube's schema (and, optionally,
//! from a language model) answered by the cube and by the source. The source
//! is the answer key; shapes the cube gets wrong stop being served from it.

use std::collections::BTreeMap;
use std::time::Instant;

use serde::Serialize;
use serde_json::{Value, json};

use super::request::Req;
use super::router::Router;
use crate::cube::{BLOCK, Cube};

#[derive(Debug, Clone, Default, Serialize)]
pub struct ShapeResult {
    pub asked: u64,
    pub cube: u64,
    pub right: u64,
    pub wrong: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub asked: usize,
    pub from_cube: usize,
    pub right: usize,
    pub wrong: usize,
    pub source_errors: usize,
    pub cube_ms_median: f64,
    pub source_ms_median: f64,
    pub shapes: BTreeMap<String, ShapeResult>,
    pub failures: Vec<Value>,
}

/// Requests over the cube's schema: every shape it answers, and some it does not.
pub fn generate(cube: &Cube, per_kind: usize) -> Vec<Value> {
    let s = &cube.schema;
    let mut out: Vec<Value> = Vec::new();
    let months: Vec<String> = {
        let mut m: Vec<String> = s.days.iter().map(|d| d[..7].to_string()).collect();
        m.sort();
        m.dedup();
        m
    };
    let pick = |v: &[String], i: usize| -> Option<String> { (!v.is_empty()).then(|| v[(i * 7919) % v.len()].clone()) };
    for kind in &s.kinds {
        let mut qs: Vec<Value> = vec![json!({"kind": kind, "metric": "count"})];
        for (f, vals) in s.facets.iter().take(4) {
            for v in vals.iter().take(2) {
                qs.push(json!({"kind": kind, "metric": "count", "where": {f: v}}));
            }
            qs.push(json!({"kind": kind, "metric": "count", "by": f}));
        }
        if s.facets.len() >= 2 {
            let ((f, a), (g, b)) = (&s.facets[0], &s.facets[1]);
            qs.push(json!({"kind": kind, "metric": "count", "where": {f: a[0], g: b[b.len() - 1]}}));
        }
        for (i, m) in s.measures.iter().take(4).enumerate() {
            for metric in ["sum", "avg", "min", "max"] {
                qs.push(json!({"kind": kind, "metric": metric, "field": m}));
            }
            if let Some(g) = pick(&s.groups, i) {
                qs.push(json!({"kind": kind, "metric": "avg", "field": m, "group": g}));
            }
            if let (Some(a), Some(b)) = (pick(&months, i), pick(&months, i + 3)) {
                let (a, b) = if a <= b { (a, b) } else { (b, a) };
                qs.push(json!({"kind": kind, "metric": "sum", "field": m, "since": a, "until": b}));
                if let Some(g) = pick(&s.groups, i + 1) {
                    qs.push(json!({"kind": kind, "metric": "avg", "field": m, "group": g, "since": a, "until": b}));
                }
            }
            if let Some((f, vals)) = s.facets.first() {
                qs.push(json!({"kind": kind, "metric": "avg", "field": m, "where": {f: vals[0]}}));
                qs.push(json!({"kind": kind, "metric": "sum", "field": m, "by": f}));
            }
            qs.push(json!({"kind": kind, "metric": "max", "field": m, "by": "group", "limit": 5}));
        }
        if s.measures.len() >= 2 {
            qs.push(json!({"kind": kind, "metric": "ratio", "field": s.measures[0], "field2": s.measures[1]}));
        }
        if let Some((b, _)) = &s.bits_field {
            qs.push(json!({"kind": kind, "metric": "distinct", "field": b}));
            if let Some((f, vals)) = s.facets.first() {
                qs.push(json!({"kind": kind, "metric": "distinct", "field": b, "where": {f: vals[0]}}));
            }
        }
        if s.id_field.is_some() {
            qs.push(json!({"kind": kind, "metric": "count", "id_range": [1, BLOCK]}));
            if let Some(m) = s.measures.first() {
                qs.push(json!({"kind": kind, "metric": "sum", "field": m, "id_range": [BLOCK + 1, 3 * BLOCK]}));
            }
            qs.push(json!({"kind": kind, "metric": "count", "id_range": [17, 12_345]}));
        }
        for r in s.ranges.iter().take(3) {
            let at = |b: f64| r.origin + b * r.width;
            let n = r.buckets as f64;
            qs.push(json!({"kind": kind, "metric": "count", "numeric": [format!("{}>={}", r.field, at((n / 4.0).floor())), format!("{}<{}", r.field, at((n / 2.0).floor()))]}));
            qs.push(json!({"kind": kind, "metric": "avg", "field": r.field, "numeric": [format!("{}>{}", r.field, at(n / 3.0 + 0.37))]}));
            // No whole bucket inside: all edges.
            qs.push(json!({"kind": kind, "metric": "sum", "field": r.field, "numeric": [format!("{}<={}", r.field, at(0.3))]}));
            qs.push(json!({"kind": kind, "metric": "count", "numeric": [format!("{}>{}", r.field, at(2.2)), format!("{}<{}", r.field, at(2.8))]}));
            if let Some((f, vals)) = s.facets.first() {
                qs.push(json!({"kind": kind, "metric": "sum", "field": r.field, "where": {f: vals[0]}, "numeric": [format!("{}<={}", r.field, at(n / 5.0 + 0.5))]}));
            }
            for p in [0.5, 0.9] {
                qs.push(json!({"kind": kind, "metric": "quantile", "field": r.field, "q": p, "approx": true}));
                qs.push(json!({"kind": kind, "metric": "quantile", "field": r.field, "q": p}));
            }
        }
        // Beyond the cube: a group, dates and a filter together.
        if let (Some(g), Some((f, vals)), Some(a)) = (pick(&s.groups, 5), s.facets.first(), pick(&months, 2)) {
            qs.push(
                json!({"kind": kind, "metric": "count", "group": g, "since": a, "until": a, "where": {f: vals[0]}}),
            );
        }
        qs.truncate(per_kind);
        out.extend(qs);
    }
    out
}

fn close(a: &Value, b: &Value) -> bool {
    match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) => (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0),
        _ => a.is_null() && b.is_null(),
    }
}

/// Whether the cube's answer matches the source's.
pub fn same(cube: &Value, truth: &Value) -> bool {
    if let Some(rows) = truth["rows"].as_array() {
        let Some(mine) = cube["rows"].as_array() else { return false };
        // Ties in count may cut the list at different keys: compare the keys both have.
        let theirs: BTreeMap<String, &Value> =
            rows.iter().map(|r| (r["key"].as_str().unwrap_or("").to_string(), r)).collect();
        if mine.len() != rows.len() {
            return false;
        }
        return mine.iter().all(|r| match theirs.get(r["key"].as_str().unwrap_or("")) {
            Some(t) => close(&r["count"], &t["count"]) && close(&r["value"], &t["value"]),
            None => {
                let last = rows.last().map(|x| &x["count"]);
                last.is_some_and(|c| close(c, &r["count"]))
            }
        });
    }
    if cube["approximate"].as_bool() == Some(true) {
        let bound = cube["error_bound"].as_f64().unwrap_or(0.0) * (1.0 + 1e-9) + 1e-9;
        return match (cube["value"].as_f64(), truth["value"].as_f64()) {
            (Some(x), Some(y)) => (x - y).abs() <= bound,
            _ => false,
        };
    }
    close(&cube["value"], &truth["value"])
        && (cube["count"].is_null() || truth["count"].is_null() || close(&cube["count"], &truth["count"]))
}

fn median(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

/// Ask every request through the router and of the source; save the results.
pub fn run(router: &mut Router, requests: &[Value]) -> Result<Report, String> {
    let origin = std::mem::replace(&mut router.origin, "selftest".into());
    // Every shape is tried on the cube again.
    router.trusted.clear();
    let mut shapes: BTreeMap<String, ShapeResult> = BTreeMap::new();
    let (mut from_cube, mut right, mut wrong, mut errors) = (0, 0, 0, 0);
    let (mut cube_ms, mut source_ms) = (Vec::new(), Vec::new());
    let mut failures = Vec::new();
    for q in requests {
        let Ok(r) = Req::parse(q) else { continue };
        let shape = r.shape();
        let e = shapes.entry(shape.clone()).or_default();
        e.asked += 1;
        let got = router.ask(q);
        let src = got["source"].as_str().unwrap_or("");
        if !src.starts_with("cube") {
            continue;
        }
        from_cube += 1;
        e.cube += 1;
        cube_ms.push(got["ms"].as_f64().unwrap_or(0.0));
        let t0 = Instant::now();
        let truth = router.exact(&r);
        source_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        let e = shapes.get_mut(&shape).unwrap();
        match truth {
            Ok(t) if same(&got, &t) => {
                right += 1;
                e.right += 1;
            }
            Ok(t) => {
                wrong += 1;
                e.wrong += 1;
                failures.push(json!({"q": q, "cube": got, "source": t}));
            }
            Err(err) => {
                errors += 1;
                e.errors += 1;
                failures.push(json!({"q": q, "cube": got, "source_error": err}));
            }
        }
    }
    router.origin = origin;
    let report = Report {
        asked: requests.len(),
        from_cube,
        right,
        wrong,
        source_errors: errors,
        cube_ms_median: median(cube_ms),
        source_ms_median: median(source_ms),
        shapes,
        failures,
    };
    let path = router.cfg.state_dir().join("selftest.json");
    std::fs::write(&path, serde_json::to_vec_pretty(&report).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    router.trusted = super::router::trusted_shapes(&router.cfg);
    Ok(report)
}
