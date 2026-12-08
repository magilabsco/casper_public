//! The digest as an indexed SQLite file, read per question.
//!
//! Loading the whole digest costs time in proportion to its size (the number
//! of groups). Here a question reads only what it names: the groups, filter
//! values and years in its own word windows, plus the few groups the top lists
//! mention. The cost is a handful of indexed lookups, about the same at any
//! data size, and the answers are identical to the full digest's.

use std::collections::BTreeSet;
use std::path::Path;

use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;

use crate::digest::{Digest, FilterFacts, GroupFacts, YearFacts};
use crate::text::normalize;

const MAX_WINDOW: usize = 8;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// Write `d` as `path` (replacing it).
pub fn write(d: &Digest, path: &Path) -> Result<u64, String> {
    let _ = std::fs::remove_file(path);
    let mut conn = Connection::open(path).map_err(err)?;
    conn.execute_batch(
        "PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
         CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
         CREATE TABLE groups (key TEXT PRIMARY KEY, facts TEXT NOT NULL);
         CREATE TABLE filters (field TEXT, value TEXT, facts TEXT NOT NULL, PRIMARY KEY (field, value));
         CREATE TABLE years (year TEXT PRIMARY KEY, facts TEXT NOT NULL);
         CREATE TABLE names (norm TEXT NOT NULL, key TEXT NOT NULL);
         CREATE TABLE vals (norm TEXT NOT NULL, field TEXT NOT NULL, value TEXT NOT NULL);
         CREATE TABLE firsts (word TEXT PRIMARY KEY) WITHOUT ROWID;
         CREATE TABLE pairs (key TEXT PRIMARY KEY, facts TEXT NOT NULL);
         CREATE TABLE families (norm TEXT PRIMARY KEY, keys TEXT NOT NULL);
         CREATE TABLE days (day TEXT PRIMARY KEY, facts TEXT NOT NULL);",
    )
    .map_err(err)?;
    let tx = conn.transaction().map_err(err)?;
    {
        let mut meta = tx.prepare("INSERT INTO meta VALUES (?1, ?2)").map_err(err)?;
        for (k, v) in [
            ("records", d.records.to_string()),
            ("record_noun", d.record_noun.clone()),
            ("group_noun", d.group_noun.clone()),
            ("kinds", json(&d.kinds)),
            ("numeric", json(&d.numeric)),
            ("distinct", json(&d.distinct)),
            ("top_groups", json(&d.top_groups)),
            ("build_ms", d.build_ms.to_string()),
            ("per_group_fields", json(&d.per_group_fields)),
            ("entity_kind", json(&d.entity_kind)),
            ("numeric_kinds", json(&d.numeric_kinds)),
            ("facet_kinds", json(&d.facet_kinds)),
            ("attrs", json(&d.attrs)),
            ("date_fields", json(&d.date_fields)),
            ("group_words", json(&d.group_words)),
        ] {
            meta.execute(params![k, v]).map_err(err)?;
        }
        let mut g = tx.prepare("INSERT INTO groups VALUES (?1, ?2)").map_err(err)?;
        let mut n = tx.prepare("INSERT INTO names VALUES (?1, ?2)").map_err(err)?;
        for (key, facts) in &d.groups {
            g.execute(params![key, serde_json::to_string(facts).map_err(err)?]).map_err(err)?;
            let nk = normalize(key);
            n.execute(params![nk, key]).map_err(err)?;
            if let Some(name) = &facts.name {
                let nn = normalize(name);
                if !nn.is_empty() && nn != nk {
                    n.execute(params![nn, key]).map_err(err)?;
                }
            }
        }
        let mut f = tx.prepare("INSERT INTO filters VALUES (?1, ?2, ?3)").map_err(err)?;
        let mut v = tx.prepare("INSERT INTO vals VALUES (?1, ?2, ?3)").map_err(err)?;
        for (field, values) in &d.filters {
            for (value, facts) in values {
                f.execute(params![field, value, serde_json::to_string(facts).map_err(err)?]).map_err(err)?;
                let nv = normalize(value);
                if nv.len() >= 3 {
                    v.execute(params![nv, field, value]).map_err(err)?;
                }
            }
        }
        let mut y = tx.prepare("INSERT INTO years VALUES (?1, ?2)").map_err(err)?;
        for (year, facts) in &d.years {
            y.execute(params![year, serde_json::to_string(facts).map_err(err)?]).map_err(err)?;
        }
        for (field, values) in &d.attrs {
            for value in values.keys() {
                let nv = normalize(value);
                if nv.len() >= 3 {
                    v.execute(params![nv, format!("@{field}"), value]).map_err(err)?;
                }
            }
        }
        let mut pr = tx.prepare("INSERT INTO pairs VALUES (?1, ?2)").map_err(err)?;
        for (key, facts) in &d.pairs {
            pr.execute(params![key, json(facts)]).map_err(err)?;
        }
        let mut fam = tx.prepare("INSERT INTO families VALUES (?1, ?2)").map_err(err)?;
        for (norm, keys) in &d.families {
            fam.execute(params![norm, json(keys)]).map_err(err)?;
        }
        let mut dy = tx.prepare("INSERT INTO days VALUES (?1, ?2)").map_err(err)?;
        for (day, facts) in &d.days {
            dy.execute(params![day, json(facts)]).map_err(err)?;
        }
    }
    tx.execute_batch(
        "CREATE INDEX names_norm ON names (norm); CREATE INDEX vals_norm ON vals (norm);
         INSERT OR IGNORE INTO firsts SELECT DISTINCT substr(norm || ' ', 1, instr(norm || ' ', ' ') - 1) FROM names;
         INSERT OR IGNORE INTO firsts SELECT DISTINCT substr(norm || ' ', 1, instr(norm || ' ', ' ') - 1) FROM vals;
         INSERT OR IGNORE INTO firsts SELECT DISTINCT substr(norm || ' ', 1, instr(norm || ' ', ' ') - 1) FROM families;",
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    drop(conn);
    Ok(std::fs::metadata(path).map_err(err)?.len())
}

/// The part of the digest `question` can use, read from `path`.
pub fn load_for(path: &Path, question: &str) -> Result<Digest, String> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .map_err(|e| format!("open {}: {e}", path.display()))?;
    let meta = |k: &str| -> Result<String, String> {
        conn.query_row("SELECT value FROM meta WHERE key = ?1", [k], |r| r.get(0)).map_err(err)
    };
    let parse = |k: &str| -> Result<Value, String> { serde_json::from_str(&meta(k)?).map_err(err) };
    let mut d = Digest {
        records: meta("records")?.parse().unwrap_or(0),
        record_noun: meta("record_noun")?,
        group_noun: meta("group_noun")?,
        kinds: serde_json::from_value(parse("kinds")?).map_err(err)?,
        numeric: serde_json::from_value(parse("numeric")?).map_err(err)?,
        distinct: serde_json::from_value(parse("distinct")?).map_err(err)?,
        top_groups: serde_json::from_value(parse("top_groups")?).map_err(err)?,
        build_ms: meta("build_ms")?.parse().unwrap_or(0),
        ..Default::default()
    };
    let opt = |k: &str| -> Option<Value> { meta(k).ok().and_then(|s| serde_json::from_str(&s).ok()) };
    let get = |k: &str| opt(k).unwrap_or(Value::Null);
    d.per_group_fields = serde_json::from_value(get("per_group_fields")).unwrap_or_default();
    d.entity_kind = serde_json::from_value(get("entity_kind")).unwrap_or_default();
    d.numeric_kinds = serde_json::from_value(get("numeric_kinds")).unwrap_or_default();
    d.facet_kinds = serde_json::from_value(get("facet_kinds")).unwrap_or_default();
    d.attrs = serde_json::from_value(get("attrs")).unwrap_or_default();
    d.date_fields = serde_json::from_value(get("date_fields")).unwrap_or_default();
    d.group_words = serde_json::from_value(get("group_words")).unwrap_or_default();

    // Every word window the parser could match, with the same singular and
    // plural variants it tries, keeping only windows whose first word starts
    // some name or value.
    let text = normalize(question);
    let words: Vec<&str> = text.split(' ').filter(|w| !w.is_empty()).collect();
    let variants = |w: &str| -> Vec<String> {
        let mut v = vec![w.to_string(), format!("{w}s")];
        if let Some(s) = w.strip_suffix('s').filter(|s| s.len() >= 3) {
            v.push(s.to_string());
        }
        v
    };
    let candidates: BTreeSet<String> = words.iter().flat_map(|w| variants(w)).collect();
    let firsts: BTreeSet<String> =
        lookup(&conn, "SELECT word FROM firsts WHERE word IN", &candidates, |r| r.get(0))?.into_iter().collect();
    let mut windows = BTreeSet::new();
    for len in 1..=MAX_WINDOW.min(words.len()) {
        for start in 0..=words.len() - len {
            let first = words[start];
            let starts =
                if len == 1 { variants(first).iter().any(|v| firsts.contains(v)) } else { firsts.contains(first) };
            if starts {
                windows.extend(variants(&words[start..start + len].join(" ")));
            }
        }
    }
    let mut keys: BTreeSet<String> =
        lookup(&conn, "SELECT key FROM names WHERE norm IN", &windows, |r| r.get(0))?.into_iter().collect();
    let values: BTreeSet<(String, String)> =
        lookup(&conn, "SELECT field, value FROM vals WHERE norm IN", &windows, |r| Ok((r.get(0)?, r.get(1)?)))?
            .into_iter()
            .collect();
    for (field, value) in &values {
        let facts: Option<String> = conn
            .query_row("SELECT facts FROM filters WHERE field = ?1 AND value = ?2", params![field, value], |r| r.get(0))
            .optional()
            .map_err(err)?;
        if let Some(f) = facts {
            let f: FilterFacts = serde_json::from_str(&f).map_err(err)?;
            keys.extend(f.top_groups.iter().map(|(k, _)| k.clone()));
            keys.extend(f.top_groups_by_year.values().flatten().map(|(k, _)| k.clone()));
            d.filters.entry(field.clone()).or_default().insert(value.clone(), f);
        }
    }
    // Facts for two named values together.
    let named: Vec<&(String, String)> = values.iter().filter(|(f, _)| !f.starts_with('@')).collect();
    let mut pair_keys = BTreeSet::new();
    for (i, a) in named.iter().enumerate() {
        for b in &named[i + 1..] {
            let (x, y) = if (a.0.as_str(), a.1.as_str()) <= (b.0.as_str(), b.1.as_str()) { (a, b) } else { (b, a) };
            pair_keys.insert(format!("{}={}&{}={}", x.0, x.1, y.0, y.1));
        }
    }
    for (key, facts) in lookup(&conn, "SELECT key, facts FROM pairs WHERE key IN", &pair_keys, |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        d.pairs.insert(key, serde_json::from_str(&facts).map_err(err)?);
    }
    // Name families, with their member groups.
    for (norm, members) in lookup(&conn, "SELECT norm, keys FROM families WHERE norm IN", &windows, |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let members: Vec<String> = serde_json::from_str(&members).map_err(err)?;
        keys.extend(members.iter().cloned());
        d.families.insert(norm, members);
    }
    // Days named as YYYY-MM-DD.
    let named_days: BTreeSet<String> = question
        .split(|c: char| !(c.is_ascii_digit() || c == '-'))
        .filter(|t| t.len() == 10 && t.as_bytes()[4] == b'-' && t.as_bytes()[7] == b'-')
        .map(String::from)
        .collect();
    for (day, facts) in lookup(&conn, "SELECT day, facts FROM days WHERE day IN", &named_days, |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let f: crate::digest::DayFacts = serde_json::from_str(&facts).map_err(err)?;
        keys.extend(f.top_groups.iter().map(|(k, _, _)| k.clone()));
        d.days.insert(day, f);
    }
    for w in &words {
        if w.len() == 4 && w.chars().all(|c| c.is_ascii_digit()) {
            let facts: Option<String> =
                conn.query_row("SELECT facts FROM years WHERE year = ?1", [w], |r| r.get(0)).optional().map_err(err)?;
            if let Some(f) = facts {
                let f: YearFacts = serde_json::from_str(&f).map_err(err)?;
                keys.extend(f.top_groups.iter().map(|(k, _)| k.clone()));
                d.years.insert(w.to_string(), f);
            }
        }
    }
    keys.extend(d.top_groups.iter().map(|(k, _)| k.clone()));
    {
        let mut group = conn.prepare_cached("SELECT facts FROM groups WHERE key = ?1").map_err(err)?;
        for key in keys {
            if let Some(f) = group.query_row([&key], |r| r.get::<_, String>(0)).optional().map_err(err)? {
                let f: GroupFacts = serde_json::from_str(&f).map_err(err)?;
                d.groups.insert(key, f);
            }
        }
    }
    d.index_names();
    Ok(d)
}

/// Rows of `sql` (ending `IN`) for every item of `items`, a few hundred at a time.
fn lookup<T>(
    conn: &Connection,
    sql: &str,
    items: &BTreeSet<String>,
    row: impl Fn(&rusqlite::Row) -> rusqlite::Result<T>,
) -> Result<Vec<T>, String> {
    let items: Vec<&String> = items.iter().collect();
    let mut out = Vec::new();
    for chunk in items.chunks(500) {
        let marks = vec!["?"; chunk.len()].join(",");
        let mut stmt = conn.prepare(&format!("{sql} ({marks})")).map_err(err)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(chunk), &row).map_err(err)?;
        for r in rows {
            out.push(r.map_err(err)?);
        }
    }
    Ok(out)
}

fn json<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_default()
}
