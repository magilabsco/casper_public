//! Workload learning: what the cube should add, from two signals.
//!
//! - Casper's own misses (`requests.jsonl`): why each was not answered.
//! - The database's query history (pg_stat_statements, MySQL's
//!   performance_schema, SQL Server's query stats, ClickHouse's query_log,
//!   Snowflake, BigQuery and Databricks history, Oracle's V$SQL): which
//!   columns are filtered on with equality or ranges, grouped by, counted
//!   distinct, divided.
//!
//! Suggestions: `extra` (day x group cells for a filter), range buckets,
//! derived `a/b` measures, the distinct-count field, new filters.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;
use serde_json::{Value, json};

use super::dialect::Dialect;
use super::profile::range_for;
use super::request::Req;
use super::router::Router;
use super::source::Conn;
use super::{Config, Field};

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Suggestion {
    pub what: String,
    pub field: String,
    pub weight: f64,
    pub from: String,
}

/// Weighted signals: (what, field) -> (weight, sources).
#[derive(Default)]
struct Signals(BTreeMap<(String, String), (f64, HashSet<String>)>);

impl Signals {
    fn add(&mut self, what: &str, field: &str, w: f64, from: &str) {
        let e = self.0.entry((what.into(), field.into())).or_default();
        e.0 += w;
        e.1.insert(from.into());
    }
}

/// Misses in Casper's request log (self-test requests left out).
fn from_log(cfg: &Config, sig: &mut Signals) -> usize {
    let Ok(text) = std::fs::read_to_string(cfg.state_dir().join("requests.jsonl")) else { return 0 };
    let mut n = 0;
    for line in text.lines() {
        let Ok(e) = serde_json::from_str::<Value>(line) else { continue };
        if e["origin"] == "selftest" {
            continue;
        }
        let Ok(r) = Req::parse(&e["q"]) else { continue };
        // Which column the workload groups by: the kind's group, or another.
        if let Some(k) = cfg.kind(&r.kind)
            && let Some(g) = k.group.as_deref()
        {
            let named =
                r.wh.iter().any(|(f, _)| f == g) || r.nums.iter().any(|(f, _, _)| f == g) || r.by.as_deref() == Some(g);
            if r.group.is_some() || r.groups_between.is_some() || r.by.as_deref() == Some("group") || named {
                sig.add("keep_group", g, 1.0, "requests");
            }
        }
        if e["source"].as_str().unwrap_or("").starts_with("cube") {
            continue;
        }
        let reason = e["reason"].as_str().unwrap_or("");
        n += 1;
        let from = if e["origin"] == "llm" { "expected requests" } else { "misses" };
        if reason.contains("a group, a date range and a filter together") {
            for (f, _) in &r.wh {
                sig.add("extra", f, 1.0, from);
            }
        }
        if reason.contains("comparisons need a scan") || reason.contains("no buckets for") {
            for (f, _, _) in &r.nums {
                sig.add("range", f, 1.0, from);
            }
        }
        if reason.contains("quantile")
            && let Some(f) = &r.field
        {
            sig.add("range", f, 0.5, from);
        }
        if reason.contains("is not in the cube")
            && reason.starts_with("measure")
            && let Some(f) = r.field.iter().chain(r.field2.iter()).find(|f| reason.contains(f.as_str()))
        {
            sig.add(if f.contains('/') { "derived" } else { "measure" }, f, 1.0, from);
        }
        if reason.starts_with("distinct")
            && let Some(f) = &r.field
        {
            sig.add("bits", f, 1.0, from);
        }
        if reason.contains("is not a cube dimension") {
            for (f, _) in &r.wh {
                if reason.starts_with(f.as_str()) {
                    sig.add("filter", f, 1.0, from);
                    sig.add("group", f, 1.0, from);
                }
            }
        }
        if reason.contains("comparisons need a scan") {
            for (f, _, _) in &r.nums {
                if reason.starts_with(f.as_str()) && !cfg.measures.contains(f) {
                    sig.add("group", f, 1.0, from);
                }
            }
        }
        if let Some(b) = r.by.as_deref().filter(|_| reason.starts_with("cannot break down")) {
            sig.add("filter", b, 1.0, from);
            sig.add("group", b, 1.0, from);
        }
    }
    n
}

/// Statements the database ran, with how often (Casper's own left out).
pub fn history(conn: &mut dyn Conn, cfg: &Config) -> Result<Vec<(String, u64)>, String> {
    let sql = match conn.dialect() {
        Dialect::Postgres => "SELECT CAST(query AS TEXT), CAST(calls AS BIGINT) FROM pg_stat_statements".to_string(),
        Dialect::Mysql => "SELECT DIGEST_TEXT, COUNT_STAR FROM performance_schema.events_statements_summary_by_digest \
                           WHERE DIGEST_TEXT IS NOT NULL"
            .into(),
        Dialect::Mssql => "SELECT CAST(t.text AS NVARCHAR(4000)), CAST(s.execution_count AS BIGINT) \
                           FROM sys.dm_exec_query_stats s CROSS APPLY sys.dm_exec_sql_text(s.sql_handle) t"
            .into(),
        Dialect::Clickhouse => "SELECT query, count() FROM system.query_log WHERE type = 'QueryFinish' \
                                AND event_date >= today() - 30 GROUP BY query"
            .into(),
        Dialect::Snowflake => {
            "SELECT query_text, COUNT(*) FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(RESULT_LIMIT => 10000)) \
                               GROUP BY query_text"
                .into()
        }
        Dialect::Bigquery => {
            let region =
                cfg.source.db.as_ref().and_then(|d| d.options.get("location").cloned()).unwrap_or_else(|| "us".into());
            format!(
                "SELECT query, COUNT(*) FROM `region-{}`.INFORMATION_SCHEMA.JOBS \
                 WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY) AND job_type = 'QUERY' GROUP BY query",
                region.to_lowercase()
            )
        }
        Dialect::Databricks => {
            "SELECT statement_text, COUNT(*) FROM system.query.history GROUP BY statement_text".into()
        }
        Dialect::Oracle => "SELECT sql_text, executions FROM v$sql".into(),
        Dialect::Sqlite | Dialect::Duckdb => return Ok(Vec::new()),
    };
    let rows = conn.query(&sql)?;
    Ok(rows
        .into_iter()
        .filter_map(|r| Some((r[0].text()?, r[1].i64().unwrap_or(1).max(1) as u64)))
        .filter(|(q, _)| !q.contains("casper_t"))
        .collect())
}

fn tokens(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let b: Vec<char> = sql.chars().collect();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '\'' {
            let mut j = i + 1;
            while j < b.len() && !(b[j] == '\'' && b.get(j + 1) != Some(&'\'')) {
                j += if b[j] == '\'' { 2 } else { 1 };
            }
            out.push("'".into());
            i = j + 1;
        } else if c == '"' || c == '`' || c == '[' {
            let close = if c == '[' { ']' } else { c };
            let j = b[i + 1..].iter().position(|x| *x == close).map_or(b.len(), |p| i + 1 + p);
            out.push(b[i + 1..j.min(b.len())].iter().collect::<String>().to_lowercase());
            i = j + 1;
        } else if c.is_alphanumeric() || c == '_' || c == '$' {
            let j =
                b[i..].iter().position(|x| !(x.is_alphanumeric() || *x == '_' || *x == '$')).map_or(b.len(), |p| i + p);
            out.push(b[i..j].iter().collect::<String>().to_lowercase());
            i = j;
        } else {
            let two: String = b[i..(i + 2).min(b.len())].iter().collect();
            if [">=", "<=", "<>", "!="].contains(&two.as_str()) {
                out.push(two);
                i += 2;
            } else {
                out.push(c.to_string());
                i += 1;
            }
        }
    }
    out
}

/// Signals from one statement.
fn from_sql(cols: &HashMap<String, String>, numeric: &HashSet<String>, sql: &str, w: f64, sig: &mut Signals) {
    let t = tokens(sql);
    let col_at = |i: usize| -> Option<&String> {
        // `alias.col` -> col
        let tok = t.get(i)?;
        if t.get(i + 1).map(String::as_str) == Some(".") {
            return None;
        }
        cols.get(tok)
    };
    let mut clause = "";
    let mut i = 0;
    while i < t.len() {
        let tok = t[i].as_str();
        match tok {
            "select" | "from" | "where" | "having" | "on" | "limit" => {
                clause = if tok == "having" { "where" } else { tok }
            }
            "group" | "order" if t.get(i + 1).map(String::as_str) == Some("by") => {
                clause = if tok == "group" { "group" } else { "order" };
                i += 1;
            }
            "distinct" if t.get(i.wrapping_sub(2)).map(String::as_str) == Some("count") => {
                if let Some(c) = col_at(i + 1).or_else(|| col_at(i + 3)) {
                    sig.add("bits", c, w, "query history");
                }
            }
            "percentile_cont" | "percentile_disc" | "quantile" | "quantileexact" | "median" | "approx_percentile"
            | "approx_quantiles" | "percentile" => {
                for j in i + 1..(i + 12).min(t.len()) {
                    if let Some(c) = col_at(j).filter(|c| numeric.contains(*c)) {
                        sig.add("range", c, w, "query history");
                        break;
                    }
                }
            }
            "/" => {
                // sum(a) / sum(b), a / b
                let back = (i.saturating_sub(3)..i).rev().find_map(|j| col_at(j).filter(|c| numeric.contains(*c)));
                let fwd = (i + 1..(i + 4).min(t.len())).find_map(|j| col_at(j).filter(|c| numeric.contains(*c)));
                if let (Some(a), Some(b)) = (back, fwd)
                    && a != b
                {
                    sig.add("derived", &format!("{a}/{b}"), w, "query history");
                }
            }
            _ => {
                if let Some(c) = col_at(i) {
                    let next = t.get(i + 1).map(String::as_str).unwrap_or("");
                    match clause {
                        "where" if matches!(next, "=" | "in") => sig.add("filter", c, w, "query history"),
                        "where" if matches!(next, "<" | ">" | "<=" | ">=" | "between") && numeric.contains(c) => {
                            sig.add("range", c, w, "query history")
                        }
                        "group" => sig.add("filter", c, w, "query history"),
                        _ => {}
                    }
                }
            }
        }
        i += 1;
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub misses_read: usize,
    pub statements_read: usize,
    pub history_note: Option<String>,
    pub suggestions: Vec<Suggestion>,
    pub applied: Vec<String>,
}

/// Suggestions from the request log and (for databases) the query history.
pub fn suggest(cfg: &Config, conn: Option<&mut dyn Conn>) -> Report {
    let mut sig = Signals::default();
    let misses = from_log(cfg, &mut sig);
    let (mut statements, mut note) = (0, None);
    if let Some(conn) = conn {
        match history(conn, cfg) {
            Ok(h) => {
                let mut cols: HashMap<String, String> = HashMap::new();
                let mut numeric: HashSet<String> = HashSet::new();
                for c in cfg.tables.values().flatten() {
                    cols.insert(c.name.to_lowercase(), c.name.clone());
                    if c.ty.numeric() {
                        numeric.insert(c.name.clone());
                    }
                }
                statements = h.len();
                for (q, calls) in h {
                    from_sql(&cols, &numeric, &q, calls as f64, &mut sig);
                }
            }
            Err(e) => note = Some(format!("query history unavailable: {}", e.chars().take(200).collect::<String>())),
        }
    }
    let kinds = &cfg.kinds;
    let has_field = |f: &str| kinds.iter().any(|k| cfg.field(k, f) != Field::Missing);
    let keep: HashMap<String, f64> =
        sig.0.iter().filter(|((w, _), _)| w == "keep_group").map(|((_, f), (x, _))| (f.clone(), *x)).collect();
    let is_column = |f: &str| {
        kinds
            .iter()
            .any(|k| cfg.column(&k.table, f).is_some_and(|c| !c.ty.numeric() || c.ty == super::dialect::Ty::Int))
    };
    let mut out: Vec<Suggestion> = sig
        .0
        .into_iter()
        .filter(|((what, f), w)| match what.as_str() {
            "extra" => cfg.filters.contains(f) || cfg.all_filters().contains(f),
            "range" => has_field(f) && !cfg.ranges.iter().any(|r| r.field == *f),
            "derived" => !cfg.derived.contains(f) && has_field(f),
            "bits" => cfg.bits.as_deref() != Some(f.as_str()) && has_field(f),
            "filter" => {
                !cfg.all_filters().contains(f)
                    && has_field(f)
                    && kinds.iter().all(|k| k.group.as_deref() != Some(f.as_str()))
            }
            "measure" => !cfg.measures.contains(f) && has_field(f),
            // Another column is asked for more than the current group is.
            "group" => {
                is_column(f)
                    && kinds.iter().all(|k| k.group.as_deref() != Some(f.as_str()))
                    && kinds.iter().filter_map(|k| k.group.as_ref()).all(|g| keep.get(g).copied().unwrap_or(0.0) < w.0)
            }
            _ => false,
        })
        .map(|((what, field), (weight, from))| {
            let mut from: Vec<String> = from.into_iter().collect();
            from.sort();
            Suggestion { what, field, weight, from: from.join(", ") }
        })
        .collect();
    out.sort_by(|a, b| b.weight.total_cmp(&a.weight));
    Report {
        misses_read: misses,
        statements_read: statements,
        history_note: note,
        suggestions: out,
        applied: Vec::new(),
    }
}

/// Apply the strongest suggestions to the configuration (the cube is rebuilt after).
pub fn apply(router: &mut Router, report: &mut Report, min_weight: f64) -> Result<Config, String> {
    let mut cfg = router.cfg.clone();
    let mut extras = 0;
    let mut group_done = false;
    for s in report.suggestions.clone() {
        if s.weight < min_weight {
            continue;
        }
        // A column that is (now) the group needs nothing else.
        if s.what != "group" && cfg.kinds.iter().any(|k| k.group.as_deref() == Some(s.field.as_str())) {
            continue;
        }
        match s.what.as_str() {
            "extra" if extras < 3 && !cfg.extra.contains(&s.field) => {
                cfg.extra.push(s.field.clone());
                extras += 1;
            }
            "range" => {
                // Bucket over the source's 1st..99th percentile.
                let kind = cfg.kinds[0].name.clone();
                let mut ends = Vec::new();
                for p in [0.01, 0.99] {
                    let q = json!({"kind": kind, "metric": "quantile", "field": s.field, "q": p});
                    if let Ok(r) = Req::parse(&q)
                        && let Ok(v) = router.exact(&r)
                        && let Some(x) = v["value"].as_f64()
                    {
                        ends.push(x);
                    }
                }
                let [lo, hi] = ends[..] else { continue };
                let pts: Vec<f64> = (0..=1000).map(|i| lo + (hi - lo) * i as f64 / 1000.0).collect();
                if !cfg.measures.contains(&s.field) {
                    cfg.measures.push(s.field.clone());
                }
                match range_for(&s.field, &pts) {
                    Some(r) => cfg.ranges.push(r),
                    None => continue,
                }
            }
            "derived" if !cfg.derived.contains(&s.field) => cfg.derived.push(s.field.clone()),
            "bits" if cfg.bits.is_none() || s.weight >= 2.0 * min_weight => cfg.bits = Some(s.field.clone()),
            "filter" if !cfg.filters.contains(&s.field) => cfg.filters.push(s.field.clone()),
            "measure" if !cfg.measures.contains(&s.field) => cfg.measures.push(s.field.clone()),
            "group" if !group_done => {
                group_done = true;
                // The asked-for column becomes the group; the old group takes its place.
                let f = s.field.clone();
                let mut old = None;
                for k in cfg.kinds.iter_mut() {
                    if cfg.tables.get(&k.table).is_some_and(|cols| cols.iter().any(|c| c.name == f)) {
                        old = k.group.replace(f.clone()).or(old);
                    }
                }
                if cfg.bits.as_deref() == Some(f.as_str()) {
                    cfg.bits = old.clone();
                }
                cfg.filters.retain(|x| *x != f);
                if let Some(o) = &old
                    && cfg.bits.is_none()
                {
                    cfg.bits = Some(o.clone());
                }
            }
            _ => continue,
        }
        report.applied.push(format!("{} {} (weight {}, from {})", s.what, s.field, s.weight, s.from));
    }
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_sql() {
        let cols: HashMap<String, String> =
            ["fare", "distance", "payment", "zone"].iter().map(|c| (c.to_string(), c.to_string())).collect();
        let numeric: HashSet<String> = ["fare", "distance"].iter().map(|c| c.to_string()).collect();
        let mut sig = Signals::default();
        from_sql(
            &cols,
            &numeric,
            "SELECT zone, SUM(fare)/SUM(distance), COUNT(DISTINCT \"payment\") FROM trips WHERE payment = 'card' AND distance > 3 GROUP BY zone",
            2.0,
            &mut sig,
        );
        let keys: Vec<(String, String)> = sig.0.keys().cloned().collect();
        assert!(keys.contains(&("derived".into(), "fare/distance".into())));
        assert!(keys.contains(&("bits".into(), "payment".into())));
        assert!(keys.contains(&("filter".into(), "payment".into())));
        assert!(keys.contains(&("range".into(), "distance".into())));
        assert!(keys.contains(&("filter".into(), "zone".into())));
    }
}
