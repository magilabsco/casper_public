//! Reading a question against the digest: what it asks (count, top, sum,
//! latest, distinct, compare) and what it names (groups, filter values,
//! years, numeric fields). Lookups go word-window by word-window into hash
//! tables, so parsing costs O(words²) of the question, whatever the data size.

use crate::digest::Digest;
use crate::text::normalize;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Intents {
    pub count: bool,
    pub top: bool,
    pub sum: bool,
    pub latest: bool,
    pub distinct: bool,
    pub compare: bool,
}

#[derive(Debug, Clone, Default)]
pub struct Parsed {
    pub intents: Intents,
    pub years: Vec<String>,
    /// Group keys named, in order of appearance.
    pub groups: Vec<String>,
    /// `(field, value)` filter values named.
    pub filters: Vec<(String, String)>,
    /// Numeric fields named.
    pub numeric: Vec<String>,
    /// The filter field a "how many different ..." question is about.
    pub distinct_field: Option<String>,
    pub words: usize,
    /// v2: a name prefix several groups share (`hall d`).
    pub family: Option<String>,
    /// v2: dates named as YYYY-MM-DD.
    pub days: Vec<String>,
    /// v2: the question's normalized words.
    pub tokens: Vec<String>,
    /// v2: a name matched several groups.
    pub ambiguous: bool,
    /// v2: the question as asked (its focus sentence), before normalizing.
    pub raw: String,
}

/// `YYYY-MM-DD` dates in `raw`.
fn days_in(raw: &str) -> Vec<String> {
    let b = raw.as_bytes();
    let mut out = Vec::new();
    let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let mut i = 0;
    while i + 10 <= b.len() {
        let shape = (0..10).all(|k| if k == 4 || k == 7 { b[i + k] == b'-' } else { digit(i + k) });
        let bounded = (i == 0 || !digit(i - 1)) && !digit(i + 10);
        if shape && bounded {
            let d = raw[i..i + 10].to_string();
            if !out.contains(&d) {
                out.push(d);
            }
            i += 10;
        } else {
            i += 1;
        }
    }
    out
}

const MAX_WINDOW: usize = 8;
const TOP_WORDS: &[&str] = &["most", "highest", "top", "largest", "biggest", "busiest", "fewest", "least"];

fn has(words: &[&str], any: &[&str]) -> bool {
    words.iter().any(|w| any.contains(w))
}

fn phrase(text: &str, any: &[&str]) -> bool {
    any.iter().any(|p| text.contains(p))
}

/// Field-name words: `labor[].tech` -> ["labor", "tech"].
pub fn field_words(field: &str) -> Vec<String> {
    normalize(&field.replace("[]", " ").replace(['.', '_'], " "))
        .split(' ')
        .filter(|w| !w.is_empty())
        .map(String::from)
        .collect()
}

/// Does a question word refer to a field word (`technicians` ~ `tech`,
/// `hours` ~ `hours`)?
pub fn refers(word: &str, field_word: &str) -> bool {
    if field_word.len() < 3 {
        return false;
    }
    word == field_word
        || (field_word.len() >= 4 && word.starts_with(field_word))
        || (word.len() >= 4 && field_word.starts_with(word))
}

/// The question a message asks: its last sentence ending in `?` (v2). A
/// message often carries context too (what the data is, how to answer),
/// whose words would otherwise read as conditions.
pub fn focus(message: &str) -> &str {
    let Some(end) = message.rfind('?') else { return message };
    let head = &message[..end];
    // Sentences end at ". ", "! ", "? " or a line break (not at "labor[].hours").
    let start =
        [". ", "! ", "? ", "\n"].iter().filter_map(|sep| head.rfind(sep).map(|i| i + sep.len())).max().unwrap_or(0);
    // Keep what follows the question mark on the same line ("Answer with its id (like X).").
    let tail_end = message[end..].find('\n').map_or(message.len(), |i| end + i);
    &message[start..tail_end]
}

pub fn parse(question: &str, digest: &Digest) -> Parsed {
    let question = if crate::v2() { focus(question) } else { question };
    let text = normalize(question);
    let raw = question.to_string();
    let words: Vec<&str> = text.split(' ').filter(|w| !w.is_empty()).collect();
    let padded = format!(" {text} ");
    let mut p = Parsed { words: words.len(), ..Default::default() };
    let v2 = crate::v2();
    if v2 {
        p.raw = raw;
        p.days = days_in(question);
        p.tokens = words.iter().map(|w| w.to_string()).collect();
    }

    p.intents.count = phrase(&padded, &[" how many ", " number of ", " count ", " how often "]);
    p.intents.top = phrase(&padded, &[" which ", " what ", " who "]) && has(&words, TOP_WORDS);
    p.intents.sum = phrase(&padded, &[" total ", " sum ", " how much ", " combined "]) && !p.intents.count;
    p.intents.latest = phrase(&padded, &[" latest ", " most recent ", " last ", " newest "]);
    p.intents.distinct = phrase(&padded, &[" different ", " distinct ", " unique "]);
    p.intents.compare = phrase(&padded, &[" or ", " than ", " compared ", " versus ", " vs "])
        && phrase(&padded, &[" more ", " fewer ", " less ", " higher ", " lower "]);

    for w in &words {
        if w.len() == 4
            && (w.starts_with("19") || w.starts_with("20"))
            && w.chars().all(|c| c.is_ascii_digit())
            && !p.years.contains(&w.to_string())
        {
            p.years.push(w.to_string());
        }
    }

    // Longest named groups and filter values first, without overlap.
    let mut used = vec![false; words.len()];
    let mut found: Vec<(usize, String)> = Vec::new();
    let mut name_ends: Vec<usize> = Vec::new();
    let mut found_filters: Vec<(usize, String, String)> = Vec::new();
    for len in (1..=MAX_WINDOW.min(words.len())).rev() {
        for start in 0..=words.len() - len {
            if used[start..start + len].iter().any(|u| *u) {
                continue;
            }
            let window = words[start..start + len].join(" ");
            if v2 && digest.names.get(&window).is_some_and(|k| k.len() > 1) && len >= 2 {
                p.ambiguous = true;
            }
            if let Some(keys) = digest.names.get(&window)
                && keys.len() == 1
            {
                // "Answer with its id (like AHU-G05)" names an example, not a group.
                let example = v2
                    && ((start >= 1 && ["like", "eg", "example"].contains(&words[start - 1]))
                        || (start >= 2 && words[start - 2] == "such" && words[start - 1] == "as"));
                // "trip_id 1" is not group 1: a bare number names a group
                // only right after the grouping's own words ("pickup_zone 48").
                let bare_number = v2
                    && window.chars().all(|c| c.is_ascii_digit() || c == ' ')
                    && !(start >= 1 && digest.group_words.iter().any(|g| g == words[start - 1]));
                let example = example || bare_number;
                name_ends.push(start + len);
                if !example && !found.iter().any(|(_, k)| k == &keys[0]) {
                    found.push((start, keys[0].clone()));
                }
                used[start..start + len].iter_mut().for_each(|u| *u = true);
                continue;
            }
            let singular = window.strip_suffix('s').filter(|w| w.len() >= 3);
            let plural = format!("{window}s");
            let values = digest
                .values
                .get(&window)
                .or_else(|| singular.and_then(|w| digest.values.get(w)))
                .or_else(|| digest.values.get(&plural));
            // "How many tickets did Green Juniper Health open": a value right
            // after a group's name is a verb there, not a condition (v2).
            let verb = v2 && len == 1 && name_ends.contains(&start);
            if let Some(values) = values.filter(|_| !verb) {
                for (field, value) in values {
                    if !found_filters.iter().any(|(_, f, v)| f == field && v == value) {
                        found_filters.push((start, field.clone(), value.clone()));
                    }
                }
                used[start..start + len].iter_mut().for_each(|u| *u = true);
            }
        }
    }

    if v2 && !digest.families.is_empty() {
        'family: for len in (1..=3.min(words.len())).rev() {
            for start in 0..=words.len() - len {
                if used[start..start + len].iter().any(|u| *u) {
                    continue;
                }
                let window = words[start..start + len].join(" ");
                if digest.families.contains_key(&window) {
                    p.family = Some(window);
                    break 'family;
                }
            }
        }
    }
    found.sort();
    p.groups = found.into_iter().map(|(_, k)| k).collect();
    // In "which customer had the most urgent tickets", what is counted
    // follows "most": those filters come first. Otherwise, in order.
    let most = words.iter().position(|w| TOP_WORDS.contains(w)).filter(|_| p.intents.top);
    found_filters.sort_by_key(|(pos, _, _)| (most.is_some_and(|m| *pos < m), *pos));
    p.filters = found_filters.into_iter().map(|(_, f, v)| (f, v)).collect();
    for field in &digest.numeric {
        let fw = field_words(field);
        if words.iter().any(|w| fw.iter().any(|f| refers(w, f))) {
            p.numeric.push(field.clone());
        }
    }
    if p.intents.distinct
        && let Some(pos) = words.iter().position(|w| ["different", "distinct", "unique"].contains(w))
    {
        let after = &words[pos + 1..];
        let mut best: Option<(usize, String)> = None;
        let attr_fields: Vec<String> =
            if v2 { digest.attrs.keys().map(|f| format!("@{f}")).collect() } else { Vec::new() };
        for field in digest.distinct.keys().chain(attr_fields.iter()) {
            if field == "_kind" {
                continue;
            }
            let fw = field_words(field);
            if let Some(i) = after.iter().take(4).position(|w| fw.iter().any(|f| refers(w, f)))
                && best.as_ref().is_none_or(|(bi, _)| i < *bi)
            {
                best = Some((i, field.clone()));
            }
        }
        p.distinct_field = best.map(|(_, f)| f);
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::digest::{FilterFacts, GroupFacts};

    fn digest() -> Digest {
        let mut d = Digest { numeric: vec!["hours".into()], ..Default::default() };
        d.groups
            .insert("HSL-C02".into(), GroupFacts { name: Some("Hall C Heat Sealer 02".into()), ..Default::default() });
        d.groups
            .insert("HSL-C03".into(), GroupFacts { name: Some("Hall C Heat Sealer 03".into()), ..Default::default() });
        d.filters.entry("kind".into()).or_default().insert("breakdown".into(), FilterFacts::default());
        d.distinct.insert("labor[].tech".into(), 16);
        d.index_names();
        d
    }

    #[test]
    fn reads_intents_and_names() {
        let d = digest();
        let p = parse("How many breakdowns did Hall C Heat Sealer 02 have in 2023?", &d);
        assert!(p.intents.count && !p.intents.top);
        assert_eq!(p.groups, ["HSL-C02"]);
        assert_eq!(p.years, ["2023"]);
        assert_eq!(p.filters, [("kind".to_string(), "breakdown".to_string())], "plurals match values");
        let p = parse("Which machine had the most breakdown work orders in 2024?", &d);
        assert!(p.intents.top);
        assert_eq!(p.filters, [("kind".to_string(), "breakdown".to_string())]);
        let p = parse("What were the total hours for HSL-C03 versus Hall C Heat Sealer 02?", &d);
        assert!(p.intents.sum);
        assert_eq!(p.groups, ["HSL-C03", "HSL-C02"]);
        assert_eq!(p.numeric, ["hours"]);
        let p = parse("How many different technicians worked here?", &d);
        assert_eq!(p.distinct_field.as_deref(), Some("labor[].tech"));
    }
}
