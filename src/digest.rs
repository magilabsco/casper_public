//! The digest: what Casper knows about an index before any question.
//!
//! Built once, at index time, with a few passes over the Leviathan index
//! (read-only). Every fact a hint needs is then a hash lookup, so answering
//! from the digest does not get slower as the data grows: counts per group
//! and year, counts per filter value (by year, by group, top groups), sums of
//! numeric fields per group and year, each group's latest record, and how
//! many distinct values each filter field has.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Instant;

use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::text::normalize;

/// The Leviathan index schema this reader understands.
pub const SCHEMA: &str = "2";
/// Filter fields with at most this many values get per-value facts.
pub const LOW_CARDINALITY: i64 = 40;
/// ... and per-group counts when they have at most this many.
const PER_GROUP_CARDINALITY: i64 = 12;
const TOP: usize = 5;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Sum {
    pub total: f64,
    pub by_year: BTreeMap<String, f64>,
}

/// Count, sum, min and max of a numeric field.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Stat {
    pub n: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl Stat {
    pub fn add(&mut self, x: f64) {
        if self.n == 0 || x < self.min {
            self.min = x;
        }
        if self.n == 0 || x > self.max {
            self.max = x;
        }
        self.n += 1;
        self.sum += x;
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Counts {
    pub total: u64,
    pub by_year: BTreeMap<String, u64>,
}

/// Records of the groups whose own record has an attribute value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AttrFacts {
    pub groups: u64,
    pub total: u64,
    pub by_year: BTreeMap<String, u64>,
    pub by_filter: BTreeMap<String, u64>,
    pub by_filter_year: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DayFacts {
    pub total: u64,
    pub stats: BTreeMap<String, Stat>,
    pub by_filter: BTreeMap<String, u64>,
    /// The day's busiest groups: (key, records, numeric stats).
    pub top_groups: Vec<(String, u64, BTreeMap<String, Stat>)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GroupFacts {
    pub name: Option<String>,
    pub total: u64,
    pub by_year: BTreeMap<String, u64>,
    /// `(id, date)` of the most recent record.
    pub latest: Option<(String, String)>,
    /// `"field=value"` -> records.
    pub by_filter: BTreeMap<String, u64>,
    /// `"field=value@year"` -> records.
    pub by_filter_year: BTreeMap<String, u64>,
    /// numeric field -> sum.
    pub sums: BTreeMap<String, Sum>,
    /// The filter values of the record this group stands for (v2).
    #[serde(default)]
    pub attrs: BTreeMap<String, String>,
    /// `"field=value"` -> `(id, date)` of the latest such record (v2).
    #[serde(default)]
    pub latest_by_filter: BTreeMap<String, (String, String)>,
    /// filter field -> distinct values within the group (v2).
    #[serde(default)]
    pub distinct: BTreeMap<String, u64>,
    /// `"arr[].member"` (by records) or `"arr[].member|arr[].number"` (by
    /// sum) -> top values (v2).
    #[serde(default)]
    pub arrays: BTreeMap<String, Vec<(String, f64)>>,
    /// numeric field -> count, sum, min, max (v2).
    #[serde(default)]
    pub stats: BTreeMap<String, Stat>,
    /// Year facts by each of the index's date fields, when it has several
    /// (the index dates a record by the first one present) (v2).
    #[serde(default)]
    pub years_by: BTreeMap<String, YearsBy>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct YearsBy {
    pub by_year: BTreeMap<String, u64>,
    pub by_filter_year: BTreeMap<String, u64>,
    /// numeric field -> year -> sum.
    pub sums: BTreeMap<String, BTreeMap<String, f64>>,
    pub latest: Option<(String, String)>,
    pub latest_by_filter: BTreeMap<String, (String, String)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FilterFacts {
    pub total: u64,
    pub by_year: BTreeMap<String, u64>,
    pub top_groups: Vec<(String, u64)>,
    pub top_groups_by_year: BTreeMap<String, Vec<(String, u64)>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct YearFacts {
    pub total: u64,
    pub top_groups: Vec<(String, u64)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Digest {
    pub records: u64,
    pub record_noun: String,
    pub group_noun: String,
    pub kinds: Vec<String>,
    pub groups: BTreeMap<String, GroupFacts>,
    /// field -> value -> facts, for low-cardinality filter fields.
    pub filters: BTreeMap<String, BTreeMap<String, FilterFacts>>,
    pub years: BTreeMap<String, YearFacts>,
    pub top_groups: Vec<(String, u64)>,
    pub numeric: Vec<String>,
    /// filter field -> distinct values.
    pub distinct: BTreeMap<String, u64>,
    pub build_ms: u64,
    /// Filter fields with per-group counts (v2 facts below are built by
    /// `extra::enrich`).
    #[serde(default)]
    pub per_group_fields: Vec<String>,
    /// `"a=x&b=y"` (fields in order) -> records with both.
    #[serde(default)]
    pub pairs: BTreeMap<String, Counts>,
    /// attribute field -> value -> facts.
    #[serde(default)]
    pub attrs: BTreeMap<String, BTreeMap<String, AttrFacts>>,
    /// The record kind groups stand for (`customers`), if any.
    #[serde(default)]
    pub entity_kind: Option<String>,
    /// normalized name prefix -> group keys.
    #[serde(default)]
    pub families: BTreeMap<String, Vec<String>>,
    /// `YYYY-MM-DD` -> facts, when the data spans few days.
    #[serde(default)]
    pub days: BTreeMap<String, DayFacts>,
    /// numeric field -> record kinds that have it.
    #[serde(default)]
    pub numeric_kinds: BTreeMap<String, Vec<String>>,
    /// filter field -> record kinds that have it.
    #[serde(default)]
    pub facet_kinds: BTreeMap<String, Vec<String>>,
    /// The index's date fields, in the order it tries them.
    #[serde(default)]
    pub date_fields: Vec<String>,
    /// Words that name the grouping (`pickup zone`, `pickup_zone`): a bare
    /// number is a group key only right after one of them.
    #[serde(default)]
    pub group_words: Vec<String>,
    /// Lookup tables built on load, not stored.
    #[serde(skip)]
    pub names: HashMap<String, Vec<String>>,
    #[serde(skip)]
    pub values: HashMap<String, Vec<(String, String)>>,
}

fn top(mut counts: Vec<(String, u64)>) -> Vec<(String, u64)> {
    counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    counts.truncate(TOP);
    counts
}

/// `$."a"."b"` for a dotted field path, for SQLite's json_extract.
fn json_path(field: &str) -> String {
    let parts: Vec<String> = field.split('.').map(|p| format!("\"{}\"", p.replace('"', ""))).collect();
    format!("$.{}", parts.join("."))
}

impl Digest {
    /// Read a Leviathan index and summarize it.
    pub fn build(index: &Path) -> Result<Digest, String> {
        let started = Instant::now();
        let conn =
            Connection::open_with_flags(index, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
                .map_err(|e| format!("open {}: {e}", index.display()))?;
        let meta = |key: &str| -> Option<String> {
            conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)).ok()
        };
        let schema = meta("schema_version").unwrap_or_default();
        if schema != SCHEMA {
            return Err(format!("{} has Leviathan schema {schema:?}; Casper reads schema {SCHEMA}", index.display()));
        }
        let config: Value = meta("config").and_then(|c| serde_json::from_str(&c).ok()).unwrap_or(Value::Null);
        let mut d = Digest {
            records: meta("record_count").and_then(|v| v.parse().ok()).unwrap_or(0),
            record_noun: config["about"]["record"].as_str().unwrap_or("record").to_string(),
            group_noun: config["about"]["group"].as_str().unwrap_or("group").to_string(),
            kinds: config["kinds"]
                .as_array()
                .map(|k| k.iter().filter_map(|k| k["name"].as_str().map(String::from)).collect())
                .unwrap_or_default(),
            ..Default::default()
        };
        let q = |e: rusqlite::Error| e.to_string();

        // Groups, their counts per year, and their latest record.
        let mut stmt = conn.prepare("SELECT key, name, record_count FROM groups").map_err(q)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, i64>(2)?)))
            .map_err(q)?;
        for row in rows {
            let (key, name, total) = row.map_err(q)?;
            d.groups.insert(key, GroupFacts { name, total: total as u64, ..Default::default() });
        }
        let mut stmt = conn
            .prepare("SELECT grp, substr(date, 1, 4), count(*) FROM records WHERE grp IS NOT NULL AND date IS NOT NULL GROUP BY 1, 2")
            .map_err(q)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))
            .map_err(q)?;
        let mut year_groups: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
        for row in rows {
            let (grp, year, n) = row.map_err(q)?;
            if let Some(g) = d.groups.get_mut(&grp) {
                g.by_year.insert(year.clone(), n as u64);
            }
            year_groups.entry(year).or_default().push((grp, n as u64));
        }
        for (year, groups) in year_groups {
            let total = groups.iter().map(|(_, n)| n).sum();
            d.years.insert(year, YearFacts { total, top_groups: top(groups) });
        }
        // Years over every record, grouped or not.
        let mut stmt = conn
            .prepare("SELECT substr(date, 1, 4), count(*) FROM records WHERE date IS NOT NULL GROUP BY 1")
            .map_err(q)?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).map_err(q)? {
            let (year, n) = row.map_err(q)?;
            d.years.entry(year).or_default().total = n as u64;
        }
        d.top_groups = top(d.groups.iter().map(|(k, g)| (k.clone(), g.total)).collect());
        let mut stmt = conn
            .prepare("SELECT grp, id, max(date) FROM records WHERE grp IS NOT NULL AND date IS NOT NULL GROUP BY grp")
            .map_err(q)?;
        for row in stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))
            .map_err(q)?
        {
            let (grp, id, date) = row.map_err(q)?;
            if let Some(g) = d.groups.get_mut(&grp) {
                g.latest = Some((id, date));
            }
        }

        // Filter fields: distinct counts for all, facts for the low-cardinality ones.
        let mut stmt = conn.prepare("SELECT field, count(*) FROM facets GROUP BY field").map_err(q)?;
        let mut low = Vec::new();
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).map_err(q)? {
            let (field, n) = row.map_err(q)?;
            d.distinct.insert(field.clone(), n as u64);
            if n <= LOW_CARDINALITY {
                low.push((field, n));
            }
        }
        if !low.is_empty() {
            let marks: Vec<String> = (1..=low.len()).map(|i| format!("?{i}")).collect();
            let sql = format!(
                "SELECT json_extract(j.value, '$[0]'), json_extract(j.value, '$[1]'), substr(r.date, 1, 4), r.grp, count(*) \
                 FROM records AS r, json_each(coalesce(r.facets, '[]')) AS j \
                 WHERE json_extract(j.value, '$[0]') IN ({}) GROUP BY 1, 2, 3, 4",
                marks.join(", ")
            );
            let per_group: Vec<&str> =
                low.iter().filter(|(_, n)| *n <= PER_GROUP_CARDINALITY).map(|(f, _)| f.as_str()).collect();
            d.per_group_fields = per_group.iter().map(|f| f.to_string()).collect();
            let mut stmt = conn.prepare(&sql).map_err(q)?;
            let names: Vec<&str> = low.iter().map(|(f, _)| f.as_str()).collect();
            let rows = stmt
                .query_map(rusqlite::params_from_iter(names), |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })
                .map_err(q)?;
            let mut by_group: BTreeMap<(String, String), BTreeMap<String, u64>> = BTreeMap::new();
            let mut by_group_year: BTreeMap<(String, String, String), Vec<(String, u64)>> = BTreeMap::new();
            for row in rows {
                let (field, value, year, grp, n) = row.map_err(q)?;
                let n = n as u64;
                let facts = d.filters.entry(field.clone()).or_default().entry(value.clone()).or_default();
                facts.total += n;
                if let Some(y) = &year {
                    *facts.by_year.entry(y.clone()).or_default() += n;
                }
                if let Some(g) = &grp {
                    *by_group.entry((field.clone(), value.clone())).or_default().entry(g.clone()).or_default() += n;
                    if let Some(y) = &year {
                        by_group_year
                            .entry((field.clone(), value.clone(), y.clone()))
                            .or_default()
                            .push((g.clone(), n));
                    }
                    if per_group.contains(&field.as_str())
                        && let Some(gf) = d.groups.get_mut(g)
                    {
                        *gf.by_filter.entry(format!("{field}={value}")).or_default() += n;
                        if let Some(y) = &year {
                            *gf.by_filter_year.entry(format!("{field}={value}@{y}")).or_default() += n;
                        }
                    }
                }
            }
            for ((field, value), groups) in by_group {
                if let Some(f) = d.filters.get_mut(&field).and_then(|v| v.get_mut(&value)) {
                    f.top_groups = top(groups.into_iter().collect());
                }
            }
            for ((field, value, year), groups) in by_group_year {
                if let Some(f) = d.filters.get_mut(&field).and_then(|v| v.get_mut(&value)) {
                    f.top_groups_by_year.insert(year, top(groups));
                }
            }
        }

        // Numeric fields: top-level keys that hold numbers in a sample, not ids.
        name_unnamed_groups(&conn, &mut d)?;
        d.numeric = numeric_fields(&conn)?;
        for field in d.numeric.clone() {
            let sql = "SELECT grp, substr(date, 1, 4), sum(CAST(json_extract(doc, ?1) AS REAL)) FROM records \
                       WHERE grp IS NOT NULL AND json_extract(doc, ?1) IS NOT NULL GROUP BY 1, 2";
            let mut stmt = conn.prepare(sql).map_err(q)?;
            let path = json_path(&field);
            let rows = stmt
                .query_map([&path], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, f64>(2)?))
                })
                .map_err(q)?;
            for row in rows {
                let (grp, year, sum) = row.map_err(q)?;
                if let Some(g) = d.groups.get_mut(&grp) {
                    let s = g.sums.entry(field.clone()).or_default();
                    s.total += sum;
                    if let Some(y) = year {
                        *s.by_year.entry(y).or_default() += sum;
                    }
                }
            }
        }
        let mut gw: Vec<String> = Vec::new();
        let mut add = |v: &Value| {
            if let Some(s) = v.as_str() {
                gw.extend(normalize(&s.replace(['.', '_'], " ")).split(' ').filter(|w| w.len() >= 3).map(String::from));
            }
        };
        add(&config["about"]["group"]);
        add(&config["fields"]["group"]);
        for k in config["kinds"].as_array().into_iter().flatten() {
            add(&k["group"]);
            add(&k["fields"]["group"]);
        }
        gw.sort();
        gw.dedup();
        d.group_words = gw;
        d.date_fields = match &config["fields"]["date"] {
            Value::String(s) => vec![s.clone()],
            Value::Array(a) => a.iter().filter_map(|v| v.as_str().map(String::from)).collect(),
            _ => Vec::new(),
        };
        crate::extra::enrich(&conn, &mut d)?;
        d.build_ms = started.elapsed().as_millis() as u64;
        d.index_names();
        Ok(d)
    }

    /// Build the lookup tables: normalized group names and keys, and
    /// normalized filter values.
    pub fn index_names(&mut self) {
        self.names.clear();
        self.values.clear();
        for (key, g) in &self.groups {
            self.names.entry(normalize(key)).or_default().push(key.clone());
            if let Some(name) = &g.name {
                let n = normalize(name);
                if !n.is_empty() && n != normalize(key) {
                    self.names.entry(n).or_default().push(key.clone());
                }
            }
        }
        for (field, values) in &self.filters {
            for value in values.keys() {
                let n = normalize(value);
                if n.len() >= 3 {
                    self.values.entry(n).or_default().push((field.clone(), value.clone()));
                }
            }
        }
        // Group attributes match as `@field` values (v2 only).
        if crate::v2() {
            for (field, values) in &self.attrs {
                for value in values.keys() {
                    let n = normalize(value);
                    if n.len() >= 3 {
                        self.values.entry(n).or_default().push((format!("@{field}"), value.clone()));
                    }
                }
            }
        }
    }

    pub fn load(path: &Path) -> Result<Digest, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        let mut d: Digest = serde_json::from_str(&text).map_err(|e| format!("parse {}: {e}", path.display()))?;
        d.index_names();
        Ok(d)
    }

    pub fn save(&self, path: &Path) -> Result<u64, String> {
        let bytes = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        std::fs::write(path, &bytes).map_err(|e| format!("write {}: {e}", path.display()))?;
        Ok(bytes.len() as u64)
    }

    /// `Name (KEY)` for a group key.
    pub fn label(&self, key: &str) -> String {
        match self.groups.get(key).and_then(|g| g.name.as_deref()) {
            Some(name) if name != key => format!("{name} ({key})"),
            _ => key.to_string(),
        }
    }
}

/// Name groups the index left unnamed from the record they stand for: a
/// reading's group `D-0001` is named by the device record whose own id is
/// `D-0001` (`devices:D-0001`), from its `name`, `title` or `label`.
fn name_unnamed_groups(conn: &Connection, d: &mut Digest) -> Result<(), String> {
    let unnamed: std::collections::HashSet<String> =
        d.groups.iter().filter(|(_, g)| g.name.is_none()).map(|(k, _)| k.clone()).collect();
    if unnamed.is_empty() {
        return Ok(());
    }
    // One pass over ids (no documents read), then only the matches' documents.
    let mut matches: HashMap<String, Vec<i64>> = HashMap::new();
    let mut stmt = conn.prepare("SELECT rowid, id FROM records").map_err(|e| e.to_string())?;
    for row in stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))).map_err(|e| e.to_string())? {
        let (rowid, id) = row.map_err(|e| e.to_string())?;
        let raw = id.split_once(':').map_or(id.as_str(), |(_, rest)| rest);
        if unnamed.contains(raw) {
            matches.entry(raw.to_string()).or_default().push(rowid);
        }
    }
    let mut doc_of = conn.prepare("SELECT doc FROM records WHERE rowid = ?1").map_err(|e| e.to_string())?;
    for (key, rowids) in matches {
        // Only an unambiguous match names a group.
        let [rowid] = rowids.as_slice() else { continue };
        let doc: String = doc_of.query_row([rowid], |r| r.get(0)).map_err(|e| e.to_string())?;
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&doc) else { continue };
        let name = ["name", "title", "label", "display_name"].iter().find_map(|f| map.get(*f).and_then(Value::as_str));
        if let (Some(name), Some(g)) = (name, d.groups.get_mut(&key)) {
            g.name = Some(name.to_string());
        }
    }
    Ok(())
}

/// Numeric fields of an index's records (as the digest finds them).
pub fn numeric_fields_of(conn: &Connection) -> Result<Vec<String>, String> {
    numeric_fields(conn)
}

fn numeric_fields(conn: &Connection) -> Result<Vec<String>, String> {
    // Evenly spaced through the index, so every kind of record is sampled.
    let max: i64 =
        conn.query_row("SELECT coalesce(max(rowid), 0) FROM records", [], |r| r.get(0)).map_err(|e| e.to_string())?;
    let step = (max / 2000).max(1);
    let mut stmt =
        conn.prepare("SELECT doc FROM records WHERE rowid % ?1 = 0 LIMIT 2000").map_err(|e| e.to_string())?;
    let docs: Vec<String> =
        stmt.query_map([step], |r| r.get(0)).map_err(|e| e.to_string())?.filter_map(Result::ok).collect();
    let mut present: BTreeMap<String, (usize, usize, std::collections::HashSet<String>)> = BTreeMap::new();
    for doc in &docs {
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(doc) else {
            continue;
        };
        for (k, v) in map {
            let entry = present.entry(k).or_default();
            entry.0 += 1;
            let num = match &v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => s.trim().parse::<f64>().ok(),
                _ => None,
            };
            if let Some(n) = num {
                entry.1 += 1;
                entry.2.insert(n.to_string());
            }
        }
    }
    let n = docs.len().max(1);
    let mut out: Vec<(String, usize)> = present
        .into_iter()
        .filter(|(k, (seen, numbers, values))| {
            let lower = k.to_ascii_lowercase();
            let id_name = lower == "id" || lower.ends_with("_id") || (lower.ends_with("id") && lower.len() <= 4);
            // Unique whole numbers are ids (or sequence numbers); unique
            // decimals are measurements.
            let whole = values.iter().all(|v| !v.contains('.'));
            let id_values = whole && values.len() * 10 >= *numbers * 9;
            !id_name && !id_values && *seen * 10 >= n && *numbers * 10 >= *seen * 9 && values.len() > 2
        })
        .map(|(k, (seen, _, _))| (k, seen))
        .collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(out.into_iter().take(8).map(|(k, _)| k).collect())
}
