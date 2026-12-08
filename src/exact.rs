//! Exact answers (v2): one value, and only when the digest determines it.
//!
//! The rules are deliberately narrow. Every condition the question names
//! must either be accounted for by a stored fact or be provably redundant
//! (all of a group's records already satisfy it); otherwise there is no
//! exact answer and the agent works the question out as usual. Ties have
//! no exact answer either.

use std::collections::BTreeMap;

use crate::digest::{Digest, GroupFacts, Stat};
use crate::question::{Parsed, field_words, refers};
use crate::text::number;

#[derive(Debug, Clone, PartialEq)]
pub struct Exact {
    /// The answer alone (a number, an id, a name or a year).
    pub value: String,
    /// One sentence saying what it is.
    pub text: String,
}

/// Conditions by field (values of one field are alternatives).
type Conds = BTreeMap<String, Vec<String>>;

fn conds_of(d: &Digest, p: &Parsed) -> Conds {
    let mut c: Conds = BTreeMap::new();
    for (f, v) in &p.filters {
        let e = c.entry(f.clone()).or_default();
        if !e.contains(v) {
            e.push(v.clone());
        }
    }
    // A value can be both a filter value of records and an attribute of
    // groups (a customer record's `plan`). Counting another kind of record
    // means the attribute; otherwise the records' own field.
    let other_kind = c.get("_kind").is_some_and(|ks| ks.iter().any(|k| Some(k) != d.entity_kind.as_ref()));
    // "Which device logged the most alert readings": the word for the kind
    // groups stand for names the groups, not records of that kind.
    if other_kind && let (Some(ek), Some(ks)) = (d.entity_kind.as_ref(), c.get_mut("_kind")) {
        ks.retain(|k| k != ek);
    }
    let twins: Vec<String> = c.keys().filter(|f| f.starts_with('@') && c.contains_key(&f[1..])).cloned().collect();
    for attr in twins {
        if other_kind {
            c.remove(&attr[1..]);
        } else {
            c.remove(&attr);
        }
    }
    c
}

fn conds_text(c: &Conds) -> String {
    c.iter()
        .map(|(f, vs)| format!("{} = {}", f.trim_start_matches('@'), vs.join(" or ")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Drop conditions every record of the group already meets.
fn reduce_for_group(g: &GroupFacts, c: &Conds) -> Option<Conds> {
    let mut out = Conds::new();
    for (f, vs) in c {
        if let Some(attr) = f.strip_prefix('@') {
            // The group's own attribute: it either has it or the count is not ours to give.
            if !g.attrs.get(attr).is_some_and(|a| vs.contains(a)) {
                return None;
            }
            continue;
        }
        let all: u64 = vs.iter().map(|v| g.by_filter.get(&format!("{f}={v}")).copied().unwrap_or(0)).sum();
        if all == g.total && g.total > 0 {
            continue;
        }
        out.insert(f.clone(), vs.clone());
    }
    Some(out)
}

/// Drop conditions every record of the day meets (a day with one kind of record).
fn reduce_day(df: &crate::digest::DayFacts, c: &Conds) -> Conds {
    c.iter()
        .filter(|(f, vs)| {
            f.starts_with('@')
                || vs.iter().map(|v| df.by_filter.get(&format!("{f}={v}")).copied().unwrap_or(0)).sum::<u64>()
                    != df.total
        })
        .map(|(f, vs)| (f.clone(), vs.clone()))
        .collect()
}

fn pair_key(a: (&str, &str), b: (&str, &str)) -> String {
    let (x, y) = if a <= b { (a, b) } else { (b, a) };
    format!("{}={}&{}={}", x.0, x.1, y.0, y.1)
}

/// Drop record conditions another condition implies (every alert reading is a reading).
fn reduce_global(d: &Digest, c: &Conds) -> Conds {
    let mut out = c.clone();
    loop {
        let singles: Vec<(String, String)> = out
            .iter()
            .filter(|(f, vs)| !f.starts_with('@') && vs.len() == 1)
            .map(|(f, vs)| (f.clone(), vs[0].clone()))
            .collect();
        let mut dropped = false;
        'search: for (f, v) in &singles {
            for (g, w) in &singles {
                if f == g {
                    continue;
                }
                let both = d.pairs.get(&pair_key((f, v), (g, w))).map(|c| c.total).unwrap_or(0);
                let other = d.filters.get(g).and_then(|m| m.get(w)).map(|x| x.total).unwrap_or(u64::MAX);
                if both > 0 && both == other {
                    out.remove(f);
                    dropped = true;
                    break 'search;
                }
            }
        }
        if !dropped {
            return out;
        }
    }
}

fn year_of(p: &Parsed) -> Result<Option<String>, ()> {
    match p.years.len() {
        0 => Ok(None),
        1 => Ok(Some(p.years[0].clone())),
        _ => Err(()),
    }
}

/// The date field the question names, when the index has several (the
/// facts by year otherwise follow the first one present on each record).
fn date_field(d: &Digest, p: &Parsed) -> Option<String> {
    if d.date_fields.len() < 2 {
        return None;
    }
    d.date_fields.iter().find(|f| field_words(f).iter().all(|w| p.tokens.iter().any(|t| refers(t, w)))).cloned()
}

fn group_count(d: &Digest, key: &str, c: &Conds, year: Option<&str>, df: Option<&str>) -> Option<u64> {
    let g = d.groups.get(key)?;
    let c = reduce_for_group(g, &reduce_global(d, c))?;
    let alt = match (df, year) {
        (Some(df), Some(_)) => Some(g.years_by.get(df)?),
        _ => None,
    };
    let by_year = alt.map_or(&g.by_year, |a| &a.by_year);
    let by_filter_year = alt.map_or(&g.by_filter_year, |a| &a.by_filter_year);
    match c.len() {
        0 => Some(match year {
            Some(y) => by_year.get(y).copied().unwrap_or(0),
            None => g.total,
        }),
        1 => {
            let (f, vs) = c.iter().next()?;
            if !d.per_group_fields.contains(f) {
                return None;
            }
            Some(
                vs.iter()
                    .map(|v| match year {
                        Some(y) => by_filter_year.get(&format!("{f}={v}@{y}")).copied().unwrap_or(0),
                        None => g.by_filter.get(&format!("{f}={v}")).copied().unwrap_or(0),
                    })
                    .sum(),
            )
        }
        _ => None,
    }
}

fn global_count(d: &Digest, c: &Conds, year: Option<&str>) -> Option<u64> {
    let c = reduce_global(d, c);
    let attrs: Vec<(&String, &Vec<String>)> = c.iter().filter(|(f, _)| f.starts_with('@')).collect();
    let facets: Vec<(&String, &Vec<String>)> = c.iter().filter(|(f, _)| !f.starts_with('@')).collect();
    match (attrs.len(), facets.len()) {
        (0, 0) => Some(match year {
            Some(y) => d.years.get(y)?.total,
            None => d.records,
        }),
        (0, 1) => {
            let (f, vs) = facets[0];
            let m = d.filters.get(f)?;
            Some(
                vs.iter()
                    .map(|v| {
                        m.get(v).map_or(0, |x| match year {
                            Some(y) => x.by_year.get(y).copied().unwrap_or(0),
                            None => x.total,
                        })
                    })
                    .sum(),
            )
        }
        (0, 2) => {
            let ((f, fv), (g, gv)) = (facets[0], facets[1]);
            let ([a], [b]) = (fv.as_slice(), gv.as_slice()) else { return None };
            let pc = d.pairs.get(&pair_key((f, a), (g, b)))?;
            Some(match year {
                Some(y) => pc.by_year.get(y).copied().unwrap_or(0),
                None => pc.total,
            })
        }
        // Attribute plus one record condition (the kind of record counted,
        // or another filter value): from the member groups' counts.
        (1, 1) => {
            let (af, avs) = attrs[0];
            let (f, vs) = facets[0];
            let am = d.attrs.get(&af[1..])?;
            if !d.per_group_fields.contains(f) {
                return None;
            }
            let mut n = 0;
            for av in avs {
                let a = am.get(av)?;
                for v in vs {
                    n += match year {
                        Some(y) => a.by_filter_year.get(&format!("{f}={v}@{y}")).copied().unwrap_or(0),
                        None => a.by_filter.get(&format!("{f}={v}")).copied().unwrap_or(0),
                    };
                }
            }
            Some(n)
        }
        _ => None,
    }
}

fn header(d: &Digest) -> String {
    format!("Exact, from Casper's digest of all {} records (computed at index time)", number(d.records as f64))
}

fn when(year: Option<&str>) -> String {
    year.map(|y| format!(" in {y}")).unwrap_or_default()
}

fn with(c: &Conds) -> String {
    if c.is_empty() { String::new() } else { format!(" with {}", conds_text(c)) }
}

fn top_unique<'a>(items: impl Iterator<Item = (&'a str, f64)>) -> Option<(&'a str, f64)> {
    let mut v: Vec<(&str, f64)> = items.filter(|(_, n)| *n > 0.0).collect();
    v.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    match v.as_slice() {
        [] => None,
        [only] => Some(*only),
        [a, b, ..] if a.1 > b.1 => Some(*a),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Metric {
    Avg,
    Min,
    Max,
}

fn metric(p: &Parsed) -> Option<Metric> {
    let has = |ws: &[&str]| p.tokens.iter().any(|t| ws.contains(&t.as_str()));
    if has(&["average", "mean", "avg"]) {
        Some(Metric::Avg)
    } else if has(&["minimum", "min", "lowest", "smallest"]) && !p.intents.top {
        Some(Metric::Min)
    } else if has(&["maximum", "max"]) && !p.intents.top {
        Some(Metric::Max)
    } else {
        None
    }
}

fn stat_value(s: &Stat, m: Option<Metric>) -> Option<f64> {
    if s.n == 0 {
        return None;
    }
    Some(match m {
        None => s.sum,
        Some(Metric::Avg) => s.sum / s.n as f64,
        Some(Metric::Min) => s.min,
        Some(Metric::Max) => s.max,
    })
}

fn metric_name(m: Option<Metric>) -> &'static str {
    match m {
        None => "total",
        Some(Metric::Avg) => "average",
        Some(Metric::Min) => "minimum",
        Some(Metric::Max) => "maximum",
    }
}

fn fmt2(x: f64) -> String {
    fmt_places(x, 2)
}

fn fmt_places(x: f64, places: usize) -> String {
    let scale = 10f64.powi(places as i32);
    let r = (x * scale).round() / scale;
    if r == r.trunc() { format!("{}", r as i64) } else { format!("{r:.places$}") }
}

/// The decimals the question asks for ("rounded to 4 decimals", "Round to
/// two decimals"), or 4.
fn places(p: &Parsed) -> usize {
    let words = ["zero", "one", "two", "three", "four", "five", "six"];
    for w in p.tokens.windows(2) {
        if w[1].starts_with("decimal") {
            if let Ok(n) = w[0].parse::<usize>() {
                return n.min(10);
            }
            if let Some(n) = words.iter().position(|x| *x == w[0]) {
                return n;
            }
        }
    }
    4
}

/// The numeric field the question means: every word of its name appears
/// ("total_amount", not fare_amount for "amount").
fn the_numeric(p: &Parsed) -> Option<&String> {
    let full: Vec<&String> =
        p.numeric.iter().filter(|f| field_words(f).iter().all(|w| p.tokens.iter().any(|t| refers(t, w)))).collect();
    match full.as_slice() {
        [one] => Some(one),
        _ => None,
    }
}

/// Conditions the question states that the parse cannot represent: a
/// number compared (`passenger_count > 1`, `at least 2`, `between 33 and
/// 63`, `from 1 to 10000`), a filter field named without a value it
/// recognized, or a second thing asked for (`which zone, and what is its
/// average`). Any of these means no exact answer.
fn unrepresented(d: &Digest, p: &Parsed, c: &Conds) -> bool {
    let raw = p.raw.to_ascii_lowercase();
    if [
        "<",
        ">",
        "!=",
        " and what ",
        " and how ",
        " and which ",
        " and its ",
        "; what ",
        ", and what ",
        ", and for ",
        " then the ",
        "separately",
    ]
    .iter()
    .any(|s| raw.contains(s))
    {
        return true;
    }
    let t = &p.tokens;
    let digit = |i: usize| t.get(i).is_some_and(|w| w.chars().next().is_some_and(|c| c.is_ascii_digit()));
    for i in 0..t.len() {
        let w = t[i].as_str();
        let next = t.get(i + 1).map(String::as_str);
        let compare = matches!(
            (w, next),
            ("more", Some("than"))
                | ("less", Some("than"))
                | ("fewer", Some("than"))
                | ("greater", Some("than"))
                | ("at", Some("least"))
                | ("at", Some("most"))
        ) && (digit(i + 2) || digit(i + 3));
        let ranged = (w == "between" && digit(i + 1))
            || (w == "from" && digit(i + 1) && t.get(i + 2).is_some_and(|x| x == "to"));
        let bound = matches!(w, "over" | "under" | "above" | "below" | "exceeding") && digit(i + 1);
        if compare || ranged || bound {
            return true;
        }
    }
    // A filter field named, but no value of it recognized.
    for field in d.distinct.keys().filter(|f| *f != "_kind") {
        let words = field_words(field);
        let named = !words.is_empty()
            && words.len() >= 2
            && words.iter().all(|w| t.iter().any(|x| x == w))
            && raw.contains(&field.to_ascii_lowercase());
        let used =
            c.contains_key(field) || c.contains_key(&format!("@{field}")) || p.distinct_field.as_deref() == Some(field);
        if named && !used {
            return true;
        }
    }
    false
}

/// The exact answer to `p`, or None.
pub fn exact(d: &Digest, p: &Parsed) -> Option<Exact> {
    if p.ambiguous {
        return None;
    }
    if unrepresented(d, p, &conds_of(d, p)) {
        return None;
    }
    let df = date_field(d, p);
    let df = df.as_deref();
    // Facts across groups only follow the index's own dates.
    let global_ok = |year: Option<&str>| df.is_none() || year.is_none();
    let c = conds_of(d, p);
    let years = year_of(p);
    let year_one = years.clone().ok().flatten();
    let year = year_one.as_deref();
    let i = &p.intents;
    let head = header(d);
    let mk = |value: String, detail: String| Some(Exact { value, text: format!("{head}: {detail}.") });

    if p.days.len() > 1 {
        return None;
    }
    let day = p.days.first().map(String::as_str);
    if day.is_some() && (i.compare || i.latest || i.distinct || !p.years.is_empty() && p.years.len() > 1) {
        return None;
    }

    // Compare two groups, or one group across two years.
    if i.compare {
        if p.groups.len() == 2 && years.is_ok() {
            let a = group_count(d, &p.groups[0], &c, year, df)?;
            let b = group_count(d, &p.groups[1], &c, year, df)?;
            if a == b {
                return None;
            }
            let (win, lose) = if a > b { (&p.groups[0], &p.groups[1]) } else { (&p.groups[1], &p.groups[0]) };
            return mk(
                d.label(win),
                format!(
                    "{} has {} records{}{}, {} has {}",
                    d.label(win),
                    number(a.max(b) as f64),
                    with(&c),
                    when(year),
                    d.label(lose),
                    number(a.min(b) as f64)
                ),
            );
        }
        if p.groups.len() == 1 && p.years.len() == 2 {
            let (y1, y2) = (&p.years[0], &p.years[1]);
            let a = group_count(d, &p.groups[0], &c, Some(y1), df)?;
            let b = group_count(d, &p.groups[0], &c, Some(y2), df)?;
            if a == b {
                return None;
            }
            let win = if a > b { y1 } else { y2 };
            return mk(
                win.clone(),
                format!(
                    "{}{}: {y1}: {}, {y2}: {}",
                    d.label(&p.groups[0]),
                    with(&c),
                    number(a as f64),
                    number(b as f64)
                ),
            );
        }
        return None;
    }

    if years.is_err() {
        return None;
    }

    if i.latest {
        let [key] = p.groups.as_slice() else { return None };
        if !p.years.is_empty() || day.is_some() {
            return None;
        }
        let g = d.groups.get(key)?;
        let rc = reduce_for_group(g, &reduce_global(d, &c))?;
        let alt = match df {
            Some(df) => Some(g.years_by.get(df)?),
            None => None,
        };
        let (id, date) = match rc.len() {
            0 => alt.map_or(g.latest.clone(), |a| a.latest.clone())?,
            1 => {
                let (f, vs) = rc.iter().next()?;
                let [v] = vs.as_slice() else { return None };
                if !d.per_group_fields.contains(f) {
                    return None;
                }
                let key = format!("{f}={v}");
                alt.map_or(g.latest_by_filter.get(&key), |a| a.latest_by_filter.get(&key))?.clone()
            }
            _ => return None,
        };
        let bare = id.split_once(':').map_or(id.as_str(), |(_, r)| r).to_string();
        return mk(
            bare.clone(),
            format!(
                "the latest record of {}{} is {bare}, dated {}",
                d.label(key),
                with(&rc),
                &date[..date.len().min(10)]
            ),
        );
    }

    // "the top-level hours field" is not a top question.
    let top_level = p.tokens.windows(2).any(|w| w[0] == "top" && w[1] == "level");
    if i.top && !top_level {
        // Inside a group's arrays: which member value is most common (or
        // carries the most of a numeric member).
        if let [key] = p.groups.as_slice() {
            let g = d.groups.get(key)?;
            let refs = |words: &[String]| words.iter().filter(|w| p.tokens.iter().any(|t| refers(t, w))).count();
            let mut best: Option<(usize, &String)> = None;
            for k in g.arrays.keys() {
                let (member, weight) = k.split_once('|').map_or((k.as_str(), None), |(m, w)| (m, Some(w)));
                let mw = field_words(member);
                let leaf = mw.last()?;
                if !p.tokens.iter().any(|t| refers(t, leaf)) {
                    continue;
                }
                let mut score = refs(&mw);
                if let Some(w) = weight {
                    let ww = field_words(w);
                    let leafw = ww.last()?;
                    if !p.tokens.iter().any(|t| refers(t, leafw)) {
                        continue;
                    }
                    score += 1;
                }
                if best.is_none_or(|(s, _)| score > s) {
                    best = Some((score, k));
                }
            }
            let (_, k) = best?;
            if !c.is_empty() || year.is_some() {
                return None;
            }
            let (v, n) = top_unique(g.arrays[k].iter().map(|(v, n)| (v.as_str(), *n)))?;
            return mk(v.to_string(), format!("in {}, the top {k} is {v} ({})", d.label(key), fmt2(n)));
        }
        if !p.groups.is_empty() {
            return None;
        }
        if let Some(dy) = day {
            if !c.is_empty() || d.date_fields.len() > 1 {
                return None;
            }
            let dfacts = d.days.get(dy)?;
            let (k, n) = top_unique(dfacts.top_groups.iter().map(|(k, n, _)| (k.as_str(), *n as f64)))?;
            return mk(d.label(k), format!("on {dy}, {} had the most records ({})", d.label(k), number(n)));
        }
        let rc = reduce_global(d, &c);
        if rc.keys().any(|f| f.starts_with('@')) || rc.len() > 1 {
            return None;
        }
        if let Some(fam) = &p.family {
            let members = d.families.get(fam)?;
            let counts: Vec<(&str, f64)> =
                members.iter().filter_map(|k| Some((k.as_str(), group_count(d, k, &rc, year, df)? as f64))).collect();
            if counts.len() != members.len() {
                return None;
            }
            let (k, n) = top_unique(counts.into_iter())?;
            return mk(
                d.label(k),
                format!(
                    "among the {fam} {}s, {} has the most records{}{} ({})",
                    d.group_noun,
                    d.label(k),
                    with(&rc),
                    when(year),
                    number(n)
                ),
            );
        }
        if !global_ok(year) {
            return None;
        }
        let list: &Vec<(String, u64)> = match (rc.iter().next(), year) {
            (Some((f, vs)), y) => {
                let [v] = vs.as_slice() else { return None };
                let ff = d.filters.get(f)?.get(v)?;
                match y {
                    Some(y) => ff.top_groups_by_year.get(y)?,
                    None => &ff.top_groups,
                }
            }
            (None, Some(y)) => &d.years.get(y)?.top_groups,
            (None, None) => &d.top_groups,
        };
        let (k, n) = top_unique(list.iter().map(|(k, n)| (k.as_str(), *n as f64)))?;
        return mk(
            d.label(k),
            format!("{} has the most records{}{} ({})", d.label(k), with(&rc), when(year), number(n)),
        );
    }

    if i.distinct {
        // "How many different sites had alert readings": with other
        // conditions, a field that is also a group attribute means the attribute.
        let field = match &p.distinct_field {
            Some(f) if !f.starts_with('@') && d.attrs.contains_key(f) && (!c.is_empty() || year.is_some()) => {
                Some(format!("@{f}"))
            }
            other => other.clone(),
        };
        match &field {
            Some(f) if f.starts_with('@') => {
                if !global_ok(year) {
                    return None;
                }
                let am = d.attrs.get(&f[1..])?;
                let rc = reduce_global(d, &c);
                let rec: Vec<(&String, &Vec<String>)> = rc.iter().filter(|(k, _)| !k.starts_with('@')).collect();
                if rc.len() != rec.len() || rec.len() > 1 {
                    return None;
                }
                let n = am
                    .values()
                    .filter(|a| match (rec.first(), year) {
                        (None, None) => a.total > 0,
                        (None, Some(y)) => a.by_year.get(y).copied().unwrap_or(0) > 0,
                        (Some((rf, rvs)), y) => rvs.iter().any(|rv| {
                            let key = match y {
                                Some(y) => format!("{rf}={rv}@{y}"),
                                None => format!("{rf}={rv}"),
                            };
                            let src = if y.is_some() { &a.by_filter_year } else { &a.by_filter };
                            src.get(&key).copied().unwrap_or(0) > 0
                        }),
                    })
                    .count();
                return mk(n.to_string(), format!("{n} different {}{}{}", &f[1..], with(&rc), when(year)));
            }
            Some(f) => {
                let rest: Conds = c.iter().filter(|(k, _)| *k != f).map(|(k, v)| (k.clone(), v.clone())).collect();
                if year.is_some() {
                    return None;
                }
                match p.groups.as_slice() {
                    [key] => {
                        let g = d.groups.get(key)?;
                        let mut rest = reduce_global(d, &rest);
                        // Counted within one kind of record when the field
                        // appears on several kinds.
                        let kinds = d.facet_kinds.get(f).map(Vec::len).unwrap_or(0);
                        let slot = match rest.remove("_kind").as_deref() {
                            Some([k]) => format!("{f}|{k}"),
                            Some(_) => return None,
                            None if kinds <= 1 => f.clone(),
                            None => return None,
                        };
                        if !reduce_for_group(g, &rest)?.is_empty() {
                            return None;
                        }
                        let n = *g.distinct.get(&slot)?;
                        return mk(n.to_string(), format!("{} has {n} different {f} values", d.label(key)));
                    }
                    [] if rest.is_empty() && d.facet_kinds.get(f).map(Vec::len).unwrap_or(0) <= 1 => {
                        let n = *d.distinct.get(f)?;
                        return mk(n.to_string(), format!("{n} different {f} values across all records"));
                    }
                    _ => return None,
                }
            }
            None => {
                // "How many distinct machines in Hall D ...": groups of a family.
                let fam = p.family.as_ref()?;
                let members = d.families.get(fam)?;
                let rc = reduce_global(d, &c);
                if rc.keys().any(|f| f.starts_with('@')) {
                    return None;
                }
                let mut n = 0;
                for k in members {
                    if group_count(d, k, &rc, year, df)? > 0 {
                        n += 1;
                    }
                }
                return mk(
                    n.to_string(),
                    format!("{n} of the {fam} {}s have records{}{}", d.group_noun, with(&rc), when(year)),
                );
            }
        }
    }

    let m = metric(p);
    let dp = places(p);
    if i.sum || m.is_some() {
        let field = the_numeric(p)?;
        // Record conditions are fine only when they select exactly the
        // kind of record the field belongs to.
        let kinds = d.numeric_kinds.get(field);
        let ok = c.iter().all(|(f, vs)| f == "_kind" && kinds.is_some_and(|ks| ks.len() == 1 && vs == ks));
        if !ok && day.is_none() {
            return None;
        }
        if let Some(dy) = day {
            if !p.groups.is_empty() || d.date_fields.len() > 1 {
                return None;
            }
            let dfacts = d.days.get(dy)?;
            if !reduce_day(dfacts, &c).is_empty() {
                return None;
            }
            let s = dfacts.stats.get(field)?;
            let x = stat_value(s, m)?;
            return mk(fmt_places(x, dp), format!("on {dy}, the {} {field} is {}", metric_name(m), fmt_places(x, dp)));
        }
        let [key] = p.groups.as_slice() else { return None };
        let g = d.groups.get(key)?;
        if m.is_none() {
            let s = g.sums.get(field)?;
            let x = match (year, df) {
                (Some(y), Some(df)) => g.years_by.get(df)?.sums.get(field)?.get(y).copied().unwrap_or(0.0),
                (Some(y), None) => s.by_year.get(y).copied().unwrap_or(0.0),
                (None, _) => s.total,
            };
            return mk(
                fmt_places(x, dp),
                format!("{}: total {field}{} is {}", d.label(key), when(year), fmt_places(x, dp)),
            );
        }
        if year.is_some() {
            return None;
        }
        let x = stat_value(g.stats.get(field)?, m)?;
        return mk(fmt_places(x, dp), format!("{}: {} {field} is {}", d.label(key), metric_name(m), fmt_places(x, dp)));
    }

    if i.count {
        if let Some(dy) = day {
            if !p.groups.is_empty() || d.date_fields.len() > 1 {
                return None;
            }
            let dfacts = d.days.get(dy)?;
            let rc = reduce_day(dfacts, &reduce_global(d, &c));
            let n = match rc.len() {
                0 => dfacts.total,
                1 => {
                    let (f, vs) = rc.iter().next()?;
                    if f.starts_with('@') || !d.per_group_fields.contains(f) {
                        return None;
                    }
                    vs.iter().map(|v| dfacts.by_filter.get(&format!("{f}={v}")).copied().unwrap_or(0)).sum()
                }
                _ => return None,
            };
            return mk(n.to_string(), format!("{} records{} on {dy}", number(n as f64), with(&rc)));
        }
        if p.family.is_some() && p.groups.is_empty() {
            return None;
        }
        return match p.groups.as_slice() {
            [key] => {
                let n = group_count(d, key, &c, year, df)?;
                mk(n.to_string(), format!("{}: {} records{}{}", d.label(key), number(n as f64), with(&c), when(year)))
            }
            [] => {
                if !global_ok(year) {
                    return None;
                }
                let n = global_count(d, &c, year)?;
                mk(n.to_string(), format!("{} records{}{}", number(n as f64), with(&c), when(year)))
            }
            _ => None,
        };
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::{AttrFacts, FilterFacts};
    use crate::question::{focus, parse};

    fn digest() -> Digest {
        let mut d = Digest { records: 100, group_noun: "customer".into(), ..Default::default() };
        d.per_group_fields = vec!["_kind".into(), "plan".into()];
        d.entity_kind = Some("customers".into());
        for (key, name, tickets, plan) in [("C-1", "Acme Works", 7, "pro"), ("C-2", "Blue Labs", 3, "starter")] {
            let mut g = GroupFacts { name: Some(name.into()), total: tickets + 1, ..Default::default() };
            g.by_filter.insert("_kind=tickets".into(), tickets);
            g.by_filter.insert("_kind=customers".into(), 1);
            g.by_filter_year.insert("_kind=tickets@2024".into(), tickets);
            g.by_year.insert("2024".into(), tickets + 1);
            g.attrs.insert("plan".into(), plan.into());
            d.groups.insert(key.into(), g);
        }
        let kinds = d.filters.entry("_kind".into()).or_default();
        kinds.insert("tickets".into(), FilterFacts { total: 10, ..Default::default() });
        kinds.insert("customers".into(), FilterFacts { total: 2, ..Default::default() });
        let mut pro = AttrFacts { groups: 1, total: 8, ..Default::default() };
        pro.by_filter_year.insert("_kind=tickets@2024".into(), 7);
        d.attrs.entry("plan".into()).or_default().insert("pro".into(), pro);
        d.attrs.entry("plan".into()).or_default().insert("starter".into(), AttrFacts::default());
        d.index_names();
        d
    }

    fn ask(d: &Digest, q: &str) -> Option<String> {
        exact(d, &parse(q, d)).map(|e| e.value)
    }

    #[test]
    #[ignore = "needs CASPER_C6=1 (v2 parsing); run with: CASPER_C6=1 cargo test -- --ignored"]
    fn exact_answers_only_what_the_digest_determines() {
        let d = digest();
        assert_eq!(
            ask(&d, "How many tickets did Acme Works open in 2024?").as_deref(),
            Some("7"),
            "the verb is not status=open"
        );
        assert_eq!(ask(&d, "How many tickets were opened by customers on the pro plan in 2024?").as_deref(), Some("7"));
        assert_eq!(
            ask(&d, "Did Acme Works or Blue Labs open more tickets in 2024?").as_deref(),
            Some("Acme Works (C-1)")
        );
        assert_eq!(ask(&d, "How many tickets did Acme Works open with more than 2 replies in 2024?"), None);
        assert_eq!(ask(&d, "Which customer opened the most tickets in 2024, and what is its plan?"), None);
    }

    #[test]
    fn focus_reads_the_question_not_the_context() {
        let m = "This folder holds tickets and orders (open and closed). Question: How many tickets did Acme open? \
                 Answer with a number.\nWork it out.";
        assert_eq!(focus(m), "Question: How many tickets did Acme open? Answer with a number.");
        assert_eq!(focus("Total labor[].hours by tech?"), "Total labor[].hours by tech?");
        assert_eq!(focus("no question here"), "no question here");
    }

    #[test]
    fn ties_have_no_top() {
        assert_eq!(top_unique([("a", 3.0), ("b", 3.0)].into_iter()), None);
        assert_eq!(top_unique([("a", 3.0), ("b", 2.0)].into_iter()), Some(("a", 3.0)));
    }
}
