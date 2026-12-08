//! Setup by rule: read the catalog and a sample of every table, decide what
//! each table and column is for, and write `casper.json`.
//!
//! - Tables with a date or time column are kinds (records); small tables with
//!   a unique key that another table's column points at are joined in.
//! - Per kind: the date column, a numeric unique id, and the group: the
//!   categorical column with the most values up to 5,000 (name hints first).
//! - Filters: categorical columns with 2-12 values; the distinct-count field:
//!   the one with the most values up to 1,024; measures: the other numbers.
//! - Range buckets on every measure, 64 wide over the 1st-99th percentile.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;

use super::dialect::{Select, Ty};
use super::source::{self, Column, Conn};
use super::store::{self, Table, parse_time};
use super::{Config, FileTable, JoinMap, KindMap, Source};
use crate::cube::RangeSpec;
use crate::cube2::Refresh;

const SAMPLE: usize = 20_000;
const GROUP_HINTS: [&str; 22] = [
    "zone",
    "location",
    "site",
    "region",
    "store",
    "customer",
    "account",
    "category",
    "department",
    "city",
    "country",
    "state",
    "team",
    "device",
    "sensor",
    "machine",
    "product",
    "user",
    "asset",
    "plant",
    "branch",
    "group",
];

/// Table profiles and the columns of every table.
pub type Profiles = (Vec<TableProfile>, BTreeMap<String, Vec<Column>>);

/// A column's sample.
#[derive(Debug, Clone, Serialize)]
pub struct Stats {
    pub name: String,
    pub ty: Ty,
    pub non_null: usize,
    pub distinct: usize,
    pub unique: bool,
    pub increasing: bool,
    #[serde(skip)]
    pub values: Vec<String>,
    #[serde(skip)]
    pub numbers: Vec<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableProfile {
    pub name: String,
    pub rows: u64,
    /// The sample is the whole table.
    pub complete: bool,
    pub columns: Vec<Stats>,
}

fn stats(name: &str, ty: Ty, values: Vec<Option<String>>) -> Stats {
    let present: Vec<String> = values.into_iter().flatten().collect();
    let set: HashSet<&String> = present.iter().collect();
    let mut ty = ty;
    if ty == Ty::Text || ty == Ty::Other {
        // Text that is all dates, or all numbers, is that.
        if !present.is_empty() && present.iter().all(|v| parse_time(v).is_some()) {
            ty = Ty::Time;
        } else if !present.is_empty() && present.iter().all(|v| v.trim().parse::<i64>().is_ok()) && ty == Ty::Other {
            ty = Ty::Int;
        }
    }
    let numbers: Vec<f64> =
        if ty.numeric() { present.iter().filter_map(|v| v.trim().parse().ok()).collect() } else { Vec::new() };
    let increasing = numbers.len() > 1 && numbers.windows(2).all(|w| w[1] > w[0]);
    let distinct = set.len();
    Stats {
        name: name.into(),
        ty,
        non_null: present.len(),
        distinct,
        unique: distinct == present.len() && !present.is_empty(),
        increasing,
        values: set.into_iter().take(2_000).cloned().collect(),
        numbers,
    }
}

/// Profile a database's tables.
pub fn profile_db(conn: &mut dyn Conn, only: Option<&[String]>) -> Result<Profiles, String> {
    let catalog = source::catalog(conn)?;
    let d = conn.dialect();
    let mut out = Vec::new();
    let mut tables = BTreeMap::new();
    for (t, cols) in &catalog {
        if only.is_some_and(|o| !o.contains(t)) {
            continue;
        }
        let from = format!("{} casper_t", d.table(t));
        let count = Select { cols: vec!["COUNT(*)".into()], from: from.clone(), ..Default::default() };
        let rows = conn.query(&count.render(d))?.first().and_then(|r| r[0].i64()).unwrap_or(0) as u64;
        let sel = Select {
            cols: cols.iter().map(|c| d.text(&format!("casper_t.{}", d.q(&c.name)))).collect(),
            from,
            limit: Some(SAMPLE as u64),
            ..Default::default()
        };
        let mut values: Vec<Vec<Option<String>>> = vec![Vec::new(); cols.len()];
        conn.stream(&sel.render(d), &mut |row| {
            for (i, v) in row.iter().enumerate().take(cols.len()) {
                values[i].push(v.text());
            }
            Ok(())
        })?;
        let columns = cols.iter().zip(values).map(|(c, v)| stats(&c.name, c.ty, v)).collect();
        out.push(TableProfile { name: t.clone(), rows, complete: rows as usize <= SAMPLE, columns });
        tables.insert(t.clone(), cols.clone());
    }
    Ok((out, tables))
}

/// Profile tables in the column store (rows sampled evenly).
pub fn profile_store(cfg: &Config) -> Result<Profiles, String> {
    let mut out = Vec::new();
    let mut tables = BTreeMap::new();
    for f in &cfg.source.files {
        let t = Table::open(&cfg.store_dir(&f.name))?;
        let n = t.rows();
        let step = n.div_ceil(SAMPLE).max(1);
        let picks: Vec<usize> = (0..n).step_by(step).collect();
        let mut columns: Vec<Stats> = Vec::new();
        let mut cols: Vec<Column> = Vec::new();
        for (c, m) in t.meta.columns.iter().enumerate() {
            columns.push(stats(&m.name, m.ty, picks.iter().map(|r| t.text(c, *r)).collect()));
            cols.push(Column { name: m.name.clone(), ty: m.ty, raw: format!("{:?}", m.ty).to_lowercase() });
        }
        // Row numbers: unique and increasing.
        out.push(TableProfile { name: f.name.clone(), rows: n as u64, complete: n <= SAMPLE, columns });
        tables.insert(f.name.clone(), cols);
    }
    Ok((out, tables))
}

fn hinted(name: &str) -> bool {
    let n = name.to_lowercase();
    GROUP_HINTS.iter().any(|h| n.contains(h))
}

fn id_like(name: &str) -> bool {
    let n = name.to_lowercase();
    n == "id" || n.ends_with("_id") || n.ends_with("id") && n.len() <= 6 || n == "key" || n.ends_with("_key")
}

/// Integers that name things rather than count or measure them.
fn code_like(name: &str) -> bool {
    let n = name.to_lowercase();
    id_like(name)
        || hinted(name)
        || ["code", "type", "kind", "class", "status", "flag", "level", "tier", "rank"].iter().any(|w| n.contains(w))
}

fn date_score(name: &str) -> i32 {
    let n = name.to_lowercase();
    let mut s = 0;
    for (w, v) in
        [("created", 5), ("opened", 5), ("start", 4), ("pickup", 4), ("date", 3), ("time", 2), ("_at", 3), ("day", 2)]
    {
        if n.contains(w) {
            s += v;
        }
    }
    if n.contains("update") || n.contains("modified") || n.contains("deleted") {
        s -= 3;
    }
    s
}

/// A round bucket width near `span / n`: 1, 2 or 5 times a power of ten.
fn nice(span: f64, n: f64) -> f64 {
    let raw = (span / n).max(1e-9);
    let p = 10f64.powf(raw.log10().floor());
    [1.0, 2.0, 5.0, 10.0].iter().map(|m| m * p).find(|w| *w >= raw).unwrap_or(10.0 * p)
}

pub fn range_for(field: &str, numbers: &[f64]) -> Option<RangeSpec> {
    let mut v: Vec<f64> = numbers.iter().copied().filter(|x| x.is_finite()).collect();
    if v.len() < 20 {
        return None;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let (lo, hi) = (v[v.len() / 100], v[v.len() - 1 - v.len() / 100]);
    if hi <= lo {
        return None;
    }
    let width = nice(hi - lo, 64.0);
    let origin = (lo / width).floor() * width;
    let buckets = (((hi - origin) / width).ceil() as u32).clamp(1, 256);
    Some(RangeSpec { field: field.into(), origin, width, buckets })
}

/// Decide the configuration from table profiles.
pub fn decide(state: &str, source: Source, profiles: &[TableProfile], tables: BTreeMap<String, Vec<Column>>) -> Config {
    let mut notes: BTreeMap<String, String> = BTreeMap::new();
    let by_name: HashMap<&str, &TableProfile> = profiles.iter().map(|p| (p.name.as_str(), p)).collect();
    // Dimension tables: a unique key, and few rows.
    let dim_key = |p: &TableProfile| -> Option<String> {
        if p.rows > 1_000_000 || !p.complete {
            return None;
        }
        p.columns
            .iter()
            .filter(|c| c.unique && c.non_null as u64 == p.rows)
            .max_by_key(|c| id_like(&c.name) as i32)
            .map(|c| c.name.clone())
    };
    let has_time = |p: &TableProfile| p.columns.iter().any(|c| c.ty == Ty::Time);
    let mut kinds = Vec::new();
    let mut joins: Vec<JoinMap> = Vec::new();
    let mut filters: Vec<String> = Vec::new();
    let mut bits_candidates: Vec<(String, usize)> = Vec::new();
    let mut measures: Vec<String> = Vec::new();
    let mut ranges: Vec<RangeSpec> = Vec::new();
    let facts: Vec<&TableProfile> = profiles.iter().filter(|p| has_time(p) && p.rows > 0).collect();
    let facts: Vec<&TableProfile> = if facts.is_empty() {
        notes.insert("kinds".into(), "no table has a date or time column; the largest table is the kind".into());
        profiles.iter().max_by_key(|p| p.rows).into_iter().collect()
    } else {
        facts
    };
    let fact_names: HashSet<&str> = facts.iter().map(|p| p.name.as_str()).collect();
    for p in &facts {
        let mut used: HashSet<String> = HashSet::new();
        let date = p
            .columns
            .iter()
            .filter(|c| c.ty == Ty::Time)
            .max_by_key(|c| (date_score(&c.name), c.distinct))
            .map(|c| c.name.clone());
        let id = p
            .columns
            .iter()
            .filter(|c| c.ty == Ty::Int && c.unique && (c.increasing || id_like(&c.name)))
            .max_by_key(|c| (c.name.eq_ignore_ascii_case("id") as i32, id_like(&c.name) as i32, c.increasing as i32))
            .map(|c| c.name.clone())
            .or_else(|| (!tables.is_empty() && is_files(&source)).then(|| store::ROW.to_string()));
        used.extend(date.iter().cloned());
        used.extend(id.iter().cloned());
        // Joins: a column whose values are a dimension table's keys.
        for q in profiles {
            if fact_names.contains(q.name.as_str()) && q.name != p.name {
                continue;
            }
            let Some(key) = (q.name != p.name).then(|| dim_key(q)).flatten() else { continue };
            let keys: HashSet<&String> =
                q.columns.iter().find(|c| c.name == key).map(|c| c.values.iter().collect()).unwrap_or_default();
            for c in &p.columns {
                if used.contains(&c.name) || c.ty == Ty::Float || c.ty == Ty::Time || c.values.is_empty() {
                    continue;
                }
                let hits = c.values.iter().filter(|v| keys.contains(v)).count();
                let named = c.name.eq_ignore_ascii_case(&key)
                    || c.name.to_lowercase().contains(&q.name.to_lowercase().trim_end_matches('s').to_string());
                // Values that are keys, and enough of the keys (a small count column is not a reference).
                let covers = c.distinct * 2 >= keys.len();
                if hits * 100 >= c.values.len() * 95 && c.distinct > 1 && (named || covers) {
                    let fields: Vec<String> = q
                        .columns
                        .iter()
                        .filter(|x| {
                            x.name != key && !x.ty.numeric() && x.distinct >= 2 && x.distinct <= crate::cube2::BITS
                        })
                        .map(|x| x.name.clone())
                        .collect();
                    if !fields.is_empty() && !joins.iter().any(|j| j.on == c.name && j.table == q.name) {
                        notes.insert(
                            format!("join {}.{}", p.name, c.name),
                            format!("{} of {} sampled values are keys of {}.{}", hits, c.values.len(), q.name, key),
                        );
                        joins.push(JoinMap { table: q.name.clone(), on: c.name.clone(), key: key.clone(), fields });
                    }
                }
            }
        }
        let group = p
            .columns
            .iter()
            .filter(|c| {
                !used.contains(&c.name)
                    && matches!(c.ty, Ty::Text | Ty::Int)
                    && c.distinct > crate::cube2::LOW
                    && c.distinct <= 5_000
                    && !c.unique
            })
            .max_by_key(|c| (hinted(&c.name) as i32, c.distinct))
            .map(|c| c.name.clone());
        used.extend(group.iter().cloned());
        for c in &p.columns {
            if used.contains(&c.name) {
                continue;
            }
            let categorical = matches!(c.ty, Ty::Text | Ty::Bool) || c.ty == Ty::Int && code_like(&c.name);
            if matches!(c.ty, Ty::Text | Ty::Int | Ty::Bool) && c.distinct >= 2 && c.distinct <= crate::cube2::LOW {
                if !filters.contains(&c.name) {
                    filters.push(c.name.clone());
                }
            } else if categorical && c.distinct > crate::cube2::LOW && c.distinct <= crate::cube2::BITS && !c.unique {
                bits_candidates.push((c.name.clone(), c.distinct));
            } else if (c.ty.numeric() && !code_like(&c.name) && !c.unique && c.distinct > crate::cube2::LOW
                || c.ty == Ty::Float)
                && !measures.contains(&c.name)
            {
                measures.push(c.name.clone());
                if let Some(r) = range_for(&c.name, &c.numbers) {
                    ranges.push(r);
                }
            }
        }
        let name = p.name.rsplit('.').next().unwrap_or(&p.name).to_lowercase();
        notes.insert(
            format!("kind {name}"),
            format!("{} rows; date {:?}, id {:?}, group {:?}", p.rows, date, id, group),
        );
        kinds.push(KindMap { name, table: p.name.clone(), group, date, id });
    }
    let bits = bits_candidates.iter().max_by_key(|(_, n)| *n).map(|(f, _)| f.clone());
    // Only tables in use.
    let used_tables: HashSet<String> =
        kinds.iter().map(|k| k.table.clone()).chain(joins.iter().map(|j| j.table.clone())).collect();
    let tables: BTreeMap<String, Vec<Column>> = tables.into_iter().filter(|(t, _)| used_tables.contains(t)).collect();
    for p in profiles {
        if !used_tables.contains(&p.name) {
            notes.insert(format!("skipped {}", p.name), "no date column and not joined".into());
        }
    }
    let _ = by_name;
    Config {
        state: state.into(),
        source,
        kinds,
        tables,
        filters,
        bits,
        measures,
        derived: Vec::new(),
        joins,
        ranges,
        extra: Vec::new(),
        refresh: Refresh::Rows { min_new_rows: 1, check_every_ms: 2_000 },
        bitmap: true,
        notes,
    }
}

fn is_files(s: &Source) -> bool {
    s.db.is_none()
}

/// Connect, profile, decide; files are read into the store first.
pub fn setup(
    source: Source,
    state: &str,
    only: Option<&[String]>,
    threads: usize,
) -> Result<(Config, Vec<TableProfile>), String> {
    match &source.db {
        Some(db) => {
            let mut conn = source::connect(db)?;
            let (profiles, tables) = profile_db(conn.as_mut(), only)?;
            Ok((decide(state, source.clone(), &profiles, tables), profiles))
        }
        None => {
            let mut cfg = decide(state, source.clone(), &[], BTreeMap::new());
            cfg.source = source.clone();
            super::build::ingest_files(&cfg, threads, false)?;
            let (profiles, tables) = profile_store(&cfg)?;
            Ok((decide(state, source, &profiles, tables), profiles))
        }
    }
}

/// Files to a source: each file is a table named after it.
pub fn files_source(paths: &[String]) -> Source {
    let mut by_name: BTreeMap<String, FileTable> = BTreeMap::new();
    for p in paths {
        let stem =
            std::path::Path::new(p).file_stem().map(|s| s.to_string_lossy().to_string()).unwrap_or_else(|| p.clone());
        by_name
            .entry(stem.clone())
            .or_insert_with(|| FileTable { name: stem, paths: Vec::new(), format: None })
            .paths
            .push(p.clone());
    }
    Source { db: None, files: by_name.into_values().collect() }
}
