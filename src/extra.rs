//! The wider digest (Casper's v2 facts), built in one more pass over the
//! index's records. Each fact answers a common kind of question in constant
//! time, whatever the data size:
//!
//! - group attributes: the filter values of the record a group stands for
//!   (a customer's plan, a device's site), and counts per attribute value;
//! - counts for two filter values together (`level=alert` and `_kind=readings`);
//! - each group's latest record per filter value, and how many distinct
//!   values each filter field has within the group;
//! - top values inside arrays of objects, per group (`parts[].sku` by
//!   records, `labor[].tech` by `labor[].hours`);
//! - count, sum, min and max of numeric fields per group, and per day when
//!   the data spans few enough days (with each day's busiest groups);
//! - group families: name prefixes several groups share (`Hall D`).

use std::collections::{BTreeMap, HashMap, HashSet};

use rusqlite::Connection;
use serde_json::Value;

use crate::digest::{AttrFacts, Counts, DayFacts, Digest, Stat, YearsBy};
use crate::text::normalize;

/// Per-day facts only when the data spans at most this many days.
const MAX_DAYS: i64 = 1_500;
/// Distinct values per group are counted for fields with at most this many values.
const DISTINCT_PER_GROUP: u64 = 5_000;
/// Values kept per array key and group, and busiest groups kept per day.
const TOP_ARRAY: usize = 3;
const TOP_DAY_GROUPS: usize = 8;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

#[derive(Default)]
struct DayAcc {
    total: u64,
    stats: BTreeMap<String, Stat>,
    by_filter: BTreeMap<String, u64>,
    groups: HashMap<String, (u64, BTreeMap<String, Stat>)>,
}

pub fn enrich(conn: &Connection, d: &mut Digest) -> Result<(), String> {
    let per_group: HashSet<String> = d.per_group_fields.iter().cloned().collect();
    let distinct_fields: HashSet<String> =
        d.distinct.iter().filter(|(_, n)| **n <= DISTINCT_PER_GROUP).map(|(f, _)| f.clone()).collect();
    let days_span: i64 = conn
        .query_row("SELECT count(DISTINCT substr(date, 1, 10)) FROM records WHERE date IS NOT NULL", [], |r| r.get(0))
        .map_err(err)?;
    let with_days = days_span > 0 && days_span <= MAX_DAYS;
    let numeric: Vec<String> = d.numeric.clone();
    let date_fields: Vec<String> = if d.date_fields.len() > 1 { d.date_fields.clone() } else { Vec::new() };
    let mut years_by: HashMap<(String, String), YearsBy> = HashMap::new();

    let mut pairs: HashMap<String, Counts> = HashMap::new();
    let mut latest: HashMap<(String, String), (String, String)> = HashMap::new();
    let mut distinct: HashMap<(String, String), HashSet<String>> = HashMap::new();
    // (grp, key) -> value -> weight
    let mut arrays: HashMap<(String, String), HashMap<String, f64>> = HashMap::new();
    let mut stats: HashMap<String, BTreeMap<String, Stat>> = HashMap::new();
    let mut numeric_kinds: BTreeMap<String, HashSet<String>> = BTreeMap::new();
    let mut days: BTreeMap<String, DayAcc> = BTreeMap::new();
    let mut entity: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let mut entity_kinds: HashMap<String, u64> = HashMap::new();
    let mut facet_kinds: BTreeMap<String, HashSet<String>> = BTreeMap::new();

    let mut stmt = conn.prepare("SELECT grp, id, date, facets, doc FROM records").map_err(err)?;
    let mut rows = stmt.query([]).map_err(err)?;
    while let Some(row) = rows.next().map_err(err)? {
        let grp: Option<String> = row.get(0).map_err(err)?;
        let id: String = row.get(1).map_err(err)?;
        let date: Option<String> = row.get(2).map_err(err)?;
        let facets: Option<String> = row.get(3).map_err(err)?;
        let facets: Vec<(String, String)> =
            facets.as_deref().and_then(|f| serde_json::from_str(f).ok()).unwrap_or_default();
        let kind = facets.iter().find(|(f, _)| f == "_kind").map(|(_, v)| v.clone());
        if let Some(k) = &kind {
            for (f, _) in &facets {
                facet_kinds.entry(f.clone()).or_default().insert(k.clone());
            }
        }
        let year = date.as_deref().filter(|d| d.len() >= 4).map(|d| d[..4].to_string());
        let day = date.as_deref().filter(|d| d.len() >= 10).map(|d| d[..10].to_string());

        // Two filter values together, overall and by year.
        let mut low: Vec<&(String, String)> = facets.iter().filter(|(f, _)| per_group.contains(f)).collect();
        low.sort();
        for i in 0..low.len() {
            for j in i + 1..low.len() {
                let key = format!("{}={}&{}={}", low[i].0, low[i].1, low[j].0, low[j].1);
                let c = pairs.entry(key).or_default();
                c.total += 1;
                if let Some(y) = &year {
                    *c.by_year.entry(y.clone()).or_default() += 1;
                }
            }
        }

        if let Some(g) = &grp {
            let raw = id.split_once(':').map_or(id.as_str(), |(_, rest)| rest);
            if raw == g {
                entity.insert(g.clone(), facets.iter().filter(|(f, _)| f != "_kind").cloned().collect());
                if let Some(k) = &kind {
                    *entity_kinds.entry(k.clone()).or_default() += 1;
                }
            }
            for (f, v) in &facets {
                if per_group.contains(f)
                    && let Some(dt) = &date
                {
                    let slot =
                        latest.entry((g.clone(), format!("{f}={v}"))).or_insert_with(|| (id.clone(), dt.clone()));
                    if dt > &slot.1 {
                        *slot = (id.clone(), dt.clone());
                    }
                }
                if distinct_fields.contains(f) {
                    distinct.entry((g.clone(), f.clone())).or_default().insert(v.clone());
                    if let Some(k) = &kind {
                        distinct.entry((g.clone(), format!("{f}|{k}"))).or_default().insert(v.clone());
                    }
                }
            }
        }

        let need_doc = !numeric.is_empty() || grp.is_some() || !date_fields.is_empty();
        if !need_doc {
            continue;
        }
        let doc: String = row.get(4).map_err(err)?;
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&doc) else { continue };
        let mut values: Vec<(&String, f64)> = Vec::new();
        for field in &numeric {
            if let Some(x) = map.get(field).and_then(number) {
                values.push((field, x));
                if let Some(k) = &kind {
                    numeric_kinds.entry(field.clone()).or_default().insert(k.clone());
                }
            }
        }
        if let Some(g) = &grp {
            for df in &date_fields {
                let Some(dt) = map.get(df).and_then(Value::as_str).filter(|s| s.len() >= 4) else { continue };
                let y = &dt[..4];
                let yb = years_by.entry((g.clone(), df.clone())).or_default();
                *yb.by_year.entry(y.to_string()).or_default() += 1;
                if yb.latest.as_ref().is_none_or(|(_, d)| dt > d.as_str()) {
                    yb.latest = Some((id.clone(), dt.to_string()));
                }
                for (f, v) in &facets {
                    if per_group.contains(f) {
                        *yb.by_filter_year.entry(format!("{f}={v}@{y}")).or_default() += 1;
                        let slot = yb
                            .latest_by_filter
                            .entry(format!("{f}={v}"))
                            .or_insert_with(|| (id.clone(), dt.to_string()));
                        if dt > slot.1.as_str() {
                            *slot = (id.clone(), dt.to_string());
                        }
                    }
                }
                for (field, x) in &values {
                    *yb.sums.entry((*field).clone()).or_default().entry(y.to_string()).or_default() += x;
                }
            }
            let s = stats.entry(g.clone()).or_default();
            for (field, x) in &values {
                s.entry((*field).clone()).or_default().add(*x);
            }
            // Arrays of objects: string members by records, and weighted by
            // each numeric member.
            for (field, v) in &map {
                let Value::Array(items) = v else { continue };
                let mut seen: HashSet<(String, String)> = HashSet::new();
                for item in items {
                    let Value::Object(obj) = item else { continue };
                    let nums: Vec<(&String, f64)> = obj.iter().filter_map(|(k, v)| number(v).map(|x| (k, x))).collect();
                    for (sub, sv) in obj {
                        let Value::String(s) = sv else { continue };
                        if s.trim().parse::<f64>().is_ok() {
                            continue;
                        }
                        let key = format!("{field}[].{sub}");
                        if seen.insert((key.clone(), s.clone())) {
                            *arrays.entry((g.clone(), key.clone())).or_default().entry(s.clone()).or_default() += 1.0;
                        }
                        for (nk, x) in &nums {
                            let wkey = format!("{key}|{field}[].{nk}");
                            *arrays.entry((g.clone(), wkey)).or_default().entry(s.clone()).or_default() += x;
                        }
                    }
                }
            }
        }
        if with_days && let Some(dy) = &day {
            let acc = days.entry(dy.clone()).or_default();
            acc.total += 1;
            for (field, x) in &values {
                acc.stats.entry((*field).clone()).or_default().add(*x);
            }
            for (f, v) in &facets {
                if per_group.contains(f) {
                    *acc.by_filter.entry(format!("{f}={v}")).or_default() += 1;
                }
            }
            if let Some(g) = &grp {
                let e = acc.groups.entry(g.clone()).or_default();
                e.0 += 1;
                for (field, x) in &values {
                    e.1.entry((*field).clone()).or_default().add(*x);
                }
            }
        }
    }

    d.pairs = pairs.into_iter().collect();
    for ((g, key), v) in latest {
        if let Some(gf) = d.groups.get_mut(&g) {
            gf.latest_by_filter.insert(key, v);
        }
    }
    for ((g, f), values) in distinct {
        if let Some(gf) = d.groups.get_mut(&g) {
            gf.distinct.insert(f, values.len() as u64);
        }
    }
    for ((g, key), values) in arrays {
        if let Some(gf) = d.groups.get_mut(&g) {
            let mut v: Vec<(String, f64)> = values.into_iter().collect();
            v.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            v.truncate(TOP_ARRAY);
            gf.arrays.insert(key, v);
        }
    }
    for ((g, df), yb) in years_by {
        if let Some(gf) = d.groups.get_mut(&g) {
            gf.years_by.insert(df, yb);
        }
    }
    for (g, s) in stats {
        if let Some(gf) = d.groups.get_mut(&g) {
            gf.stats = s;
        }
    }
    d.facet_kinds = facet_kinds.into_iter().map(|(f, k)| (f, k.into_iter().collect())).collect();
    d.numeric_kinds = numeric_kinds.into_iter().map(|(f, k)| (f, k.into_iter().collect())).collect();
    for (day, acc) in days {
        let mut groups: Vec<(String, u64, BTreeMap<String, Stat>)> =
            acc.groups.into_iter().map(|(g, (n, s))| (g, n, s)).collect();
        groups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        groups.truncate(TOP_DAY_GROUPS);
        d.days
            .insert(day, DayFacts { total: acc.total, stats: acc.stats, by_filter: acc.by_filter, top_groups: groups });
    }

    // Group attributes, and counts per attribute value from member groups.
    d.entity_kind = entity_kinds.into_iter().max_by_key(|(_, n)| *n).map(|(k, _)| k);
    for (g, attrs) in entity {
        let Some(gf) = d.groups.get_mut(&g) else { continue };
        for (f, v) in attrs {
            gf.attrs.insert(f, v);
        }
    }
    let mut attrs: BTreeMap<String, BTreeMap<String, AttrFacts>> = BTreeMap::new();
    for gf in d.groups.values() {
        for (f, v) in &gf.attrs {
            let a = attrs.entry(f.clone()).or_default().entry(v.clone()).or_default();
            a.groups += 1;
            a.total += gf.total;
            for (y, n) in &gf.by_year {
                *a.by_year.entry(y.clone()).or_default() += n;
            }
            for (k, n) in &gf.by_filter {
                *a.by_filter.entry(k.clone()).or_default() += n;
            }
            for (k, n) in &gf.by_filter_year {
                *a.by_filter_year.entry(k.clone()).or_default() += n;
            }
        }
    }
    attrs.retain(|_, values| values.len() as i64 <= crate::digest::LOW_CARDINALITY);
    d.attrs = attrs;

    // Families: name prefixes of one to three words that several groups
    // share, but not most of them, and that are not a group's whole name.
    let names: Vec<(String, Vec<String>)> = d
        .groups
        .iter()
        .map(|(k, g)| (k.clone(), normalize(g.name.as_deref().unwrap_or(k)).split(' ').map(String::from).collect()))
        .collect();
    let whole: HashSet<String> = names.iter().map(|(_, w)| w.join(" ")).collect();
    let mut families: HashMap<String, Vec<String>> = HashMap::new();
    for (key, words) in &names {
        for len in 1..=3.min(words.len().saturating_sub(1)) {
            families.entry(words[..len].join(" ")).or_default().push(key.clone());
        }
    }
    let limit = d.groups.len() / 2;
    d.families = families
        .into_iter()
        .filter(|(prefix, keys)| keys.len() >= 2 && keys.len() <= limit && !whole.contains(prefix) && prefix.len() >= 3)
        .collect();
    Ok(())
}
