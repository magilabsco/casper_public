//! The hint strategies ("arms"). Each one only adds information to what
//! the model already gets, so a poor choice costs a few hundred tokens and
//! never takes away the model's way to the right answer.
//!
//! - `none`: no hint (today's behaviour).
//! - `answer`: exact facts for the question as parsed, from the digest.
//! - `entity`: the named groups' totals, recent years and latest record.
//! - `scoped`: the top three records in the named group (a live search).
//! - `breakdown`: a named filter value or year by year and its top groups.
//! - `nudge`: a reminder that counts come from `aggregate`.
//!
//! Every arm but `scoped` is a digest lookup: constant time in the data size.

use serde_json::{Value, json};

use crate::digest::{Digest, FilterFacts};
use crate::question::Parsed;
use crate::text::number;

/// Ask Leviathan a tool call (for `scoped`).
pub type Probe<'a> = dyn FnMut(&str, Value) -> Option<Value> + 'a;

const RECENT_YEARS: usize = 6;
const HEADER: &str = "Exact figures from Casper's digest of this index (computed over every record at index time):";

fn group_count(d: &Digest, key: &str, p: &Parsed) -> Option<String> {
    let g = d.groups.get(key)?;
    let label = d.label(key);
    if let Some((field, value)) = p.filters.iter().find(|(f, v)| g.by_filter.contains_key(&format!("{f}={v}"))) {
        let key = format!("{field}={value}");
        if p.years.is_empty() {
            return Some(format!("{label}: {} records with {field} = {value}.", number(g.by_filter[&key] as f64)));
        }
        let parts: Vec<String> = p
            .years
            .iter()
            .map(|y| {
                format!("{y}: {}", number(g.by_filter_year.get(&format!("{key}@{y}")).copied().unwrap_or(0) as f64))
            })
            .collect();
        return Some(format!("{label}: records with {field} = {value}: {}.", parts.join(", ")));
    }
    if p.years.is_empty() {
        return Some(format!("{label}: {} records in total.", number(g.total as f64)));
    }
    let parts: Vec<String> =
        p.years.iter().map(|y| format!("{y}: {}", number(g.by_year.get(y).copied().unwrap_or(0) as f64))).collect();
    Some(format!("{label}: {} records.", parts.join(", ")))
}

/// The first named filter value the digest has facts for.
fn filter_facts<'a>(d: &'a Digest, p: &Parsed) -> Option<(&'a str, &'a str, &'a FilterFacts)> {
    p.filters.iter().find_map(|(field, value)| {
        let (field, values) = d.filters.get_key_value(field)?;
        let (value, facts) = values.get_key_value(value)?;
        Some((field.as_str(), value.as_str(), facts))
    })
}

fn top_line(d: &Digest, top: &[(String, u64)]) -> String {
    top.iter().map(|(k, n)| format!("{} {}", d.label(k), number(*n as f64))).collect::<Vec<_>>().join("; ")
}

/// Exact facts for the question as parsed, or None when the digest has none.
pub fn answer(d: &Digest, p: &Parsed) -> Option<String> {
    let mut lines = Vec::new();
    let i = &p.intents;
    if i.top {
        if let Some((field, value, f)) = filter_facts(d, p) {
            match p.years.first() {
                Some(y) => {
                    if let Some(top) = f.top_groups_by_year.get(y) {
                        lines.push(format!(
                            "Most {field} = {value} records in {y} by {}: {}.",
                            d.group_noun,
                            top_line(d, top)
                        ));
                    }
                }
                None => lines.push(format!(
                    "Most {field} = {value} records by {}: {}.",
                    d.group_noun,
                    top_line(d, &f.top_groups)
                )),
            }
        } else if let Some(y) = p.years.first() {
            if let Some(yf) = d.years.get(y) {
                lines.push(format!("Most records in {y} by {}: {}.", d.group_noun, top_line(d, &yf.top_groups)));
            }
        } else if !d.top_groups.is_empty() {
            lines.push(format!("Most records by {}: {}.", d.group_noun, top_line(d, &d.top_groups)));
        }
    }
    if i.sum && !p.numeric.is_empty() {
        for key in p.groups.iter().take(2) {
            for field in p.numeric.iter().take(1) {
                if let Some(s) = d.groups.get(key).and_then(|g| g.sums.get(field)) {
                    let label = d.label(key);
                    if p.years.is_empty() {
                        lines.push(format!("{label}: total {field} {}.", number(s.total)));
                    } else {
                        let parts: Vec<String> = p
                            .years
                            .iter()
                            .map(|y| format!("{y}: {}", number(s.by_year.get(y).copied().unwrap_or(0.0))))
                            .collect();
                        lines.push(format!("{label}: total {field} {}.", parts.join(", ")));
                    }
                }
            }
        }
    }
    if i.latest {
        for key in p.groups.iter().take(2) {
            if let Some((id, date)) = d.groups.get(key).and_then(|g| g.latest.as_ref()) {
                lines.push(format!(
                    "{}: latest record {id} dated {}.",
                    d.label(key),
                    date.chars().take(10).collect::<String>()
                ));
            }
        }
    }
    if i.distinct
        && let Some(field) = &p.distinct_field
        && let Some(n) = d.distinct.get(field)
    {
        lines.push(format!("{field}: {} distinct values across all records.", number(*n as f64)));
    }
    if (i.count || i.compare) && lines.is_empty() {
        if !p.groups.is_empty() {
            lines.extend(p.groups.iter().take(3).filter_map(|k| group_count(d, k, p)));
        } else if let Some((field, value, f)) = filter_facts(d, p) {
            if p.years.is_empty() {
                lines.push(format!("Records with {field} = {value}: {} in total.", number(f.total as f64)));
            } else {
                let parts: Vec<String> = p
                    .years
                    .iter()
                    .map(|y| format!("{y}: {}", number(f.by_year.get(y).copied().unwrap_or(0) as f64)))
                    .collect();
                lines.push(format!("Records with {field} = {value}: {}.", parts.join(", ")));
            }
        } else if !p.years.is_empty() {
            let parts: Vec<String> = p
                .years
                .iter()
                .map(|y| format!("{y}: {}", number(d.years.get(y).map(|f| f.total).unwrap_or(0) as f64)))
                .collect();
            lines.push(format!("All records: {}.", parts.join(", ")));
        }
    }
    if lines.is_empty() {
        return None;
    }
    // Figures apply at most one named condition; say so, so a partial fact
    // is not mistaken for the answer to a question with several.
    if p.filters.len() > 1 {
        let all: Vec<String> = p.filters.iter().map(|(f, v)| format!("{f} = {v}")).collect();
        lines.push(format!(
            "These figures apply at most one of the conditions the question names ({}); combine conditions with the aggregate tool.",
            all.join(", ")
        ));
    }
    Some(format!("{HEADER}\n{}", lines.join("\n")))
}

pub fn entity(d: &Digest, p: &Parsed) -> Option<String> {
    let lines: Vec<String> = p
        .groups
        .iter()
        .take(2)
        .filter_map(|key| {
            let g = d.groups.get(key)?;
            let years: Vec<String> =
                g.by_year.iter().rev().take(RECENT_YEARS).map(|(y, n)| format!("{y}: {}", number(*n as f64))).collect();
            let mut line = format!("{}: {} records in total", d.label(key), number(g.total as f64));
            if !years.is_empty() {
                line.push_str(&format!("; by year {}", years.join(", ")));
            }
            if let Some((id, date)) = &g.latest {
                line.push_str(&format!("; latest {id} ({})", date.chars().take(10).collect::<String>()));
            }
            Some(format!("{line}."))
        })
        .collect();
    if lines.is_empty() { None } else { Some(format!("{HEADER}\n{}", lines.join("\n"))) }
}

pub fn breakdown(d: &Digest, p: &Parsed) -> Option<String> {
    if let Some((field, value, f)) = filter_facts(d, p) {
        let years: Vec<String> =
            f.by_year.iter().rev().take(RECENT_YEARS).map(|(y, n)| format!("{y}: {}", number(*n as f64))).collect();
        return Some(format!(
            "{HEADER}\n{field} = {value}: {} records; by year {}; most by {}: {}.",
            number(f.total as f64),
            years.join(", "),
            d.group_noun,
            top_line(d, &f.top_groups)
        ));
    }
    let y = p.years.first()?;
    let yf = d.years.get(y)?;
    Some(format!(
        "{HEADER}\nIn {y}: {} records; most by {}: {}.",
        number(yf.total as f64),
        d.group_noun,
        top_line(d, &yf.top_groups)
    ))
}

pub fn scoped(question: &str, p: &Parsed, probe: &mut Probe<'_>) -> Option<String> {
    let key = p.groups.first()?;
    let result = probe("search", json!({"query": question, "group": key, "limit": 3, "format": "json"}))?;
    let cards = result["results"].as_array()?;
    if cards.is_empty() {
        return None;
    }
    let lines: Vec<String> = cards
        .iter()
        .map(|c| {
            format!(
                "- {} {} ({})",
                c["id"].as_str().unwrap_or("?"),
                c["title"].as_str().unwrap_or(""),
                c["date"].as_str().map(|d| d.chars().take(10).collect::<String>()).unwrap_or_default()
            )
        })
        .collect();
    Some(format!(
        "Most relevant records within {key} (ranked search, scoped to that {}):\n{}",
        "group",
        lines.join("\n")
    ))
}

/// `answer_exact`: the same facts, said to be complete (v2).
pub const TRUST: &str = "These figures are exact and complete for the whole index (every record, counted at index \
time). Answer from them directly; there is no need to check them with tools.";

pub const NUDGE: &str = "For how many, how much, which has the most, or how many different: call the aggregate tool \
(group, where, since/until, by, metric, field, numeric) instead of reading or scripting over records. It counts every \
matching record exactly and returns in milliseconds.";

/// The hint `arm` would add, or None when it has nothing for this question.
pub fn hint(arm: &str, question: &str, d: &Digest, p: &Parsed, probe: &mut Probe<'_>) -> Option<String> {
    match arm {
        "answer" => answer(d, p),
        "entity" => entity(d, p),
        "scoped" => scoped(question, p, probe),
        "breakdown" => breakdown(d, p),
        "nudge" => Some(NUDGE.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::GroupFacts;
    use crate::question::parse;

    #[test]
    fn answers_count_top_and_latest_from_the_digest() {
        let mut d = Digest { group_noun: "asset".into(), ..Default::default() };
        let mut g = GroupFacts {
            name: Some("Press 01".into()),
            total: 30,
            latest: Some(("R-9".into(), "2024-05-01T00:00:00".into())),
            ..Default::default()
        };
        g.by_year.insert("2023".into(), 12);
        g.by_filter.insert("kind=breakdown".into(), 4);
        d.groups.insert("P-01".into(), g);
        let ff = FilterFacts { total: 9, top_groups: vec![("P-01".into(), 4)], ..Default::default() };
        d.filters.entry("kind".into()).or_default().insert("breakdown".into(), ff);
        d.index_names();
        let mut probe = |_: &str, _: Value| None;
        let h = hint("answer", "", &d, &parse("How many records did Press 01 have in 2023?", &d), &mut probe).unwrap();
        assert!(h.contains("Press 01 (P-01): 2023: 12 records"), "{h}");
        let h = answer(&d, &parse("How many breakdown jobs did Press 01 have?", &d)).unwrap();
        assert!(h.contains("4 records with kind = breakdown"), "{h}");
        let h = answer(&d, &parse("Which asset had the most breakdowns?", &d)).unwrap();
        assert!(h.contains("Press 01 (P-01) 4"), "{h}");
        let h = answer(&d, &parse("What is the latest record for P-01?", &d)).unwrap();
        assert!(h.contains("R-9 dated 2024-05-01"), "{h}");
        assert!(answer(&d, &parse("Tell me a story", &d)).is_none());
    }
}
