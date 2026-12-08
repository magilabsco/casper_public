//! Training at index time, without the LLM.
//!
//! Casper writes questions about the data in several phrasings, with exact
//! answers from the digest, reads each one as it would a real question, and
//! scores every digest-backed arm: does its hint carry the answer, and what
//! does the hint cost in tokens and lookup time. An arm whose hint carries the
//! answer is assumed to save part of a typical run's cost (`saving`); online
//! learning from real runs corrects that assumption. `scoped` needs live
//! searches and is left to online learning.

use serde::Serialize;

use crate::digest::Digest;
use crate::features::features;
use crate::policy::Policy;
use crate::question::parse;
use crate::rng::Rng;
use crate::text::{number, tokens};
use crate::{Weights, arms};

/// A generated question with its exact answer.
#[derive(Debug, Clone, Serialize)]
pub struct Question {
    pub kind: &'static str,
    pub question: String,
    pub answer: String,
}

#[derive(Debug, Clone, Copy)]
pub struct Assumptions {
    /// A typical run's tokens and seconds without a hint.
    pub base_tokens: f64,
    pub base_seconds: f64,
    /// Share of that cost a hint carrying the answer saves.
    pub saving: f64,
    /// How much one self-play observation counts against a real run.
    pub weight: f64,
}

impl Default for Assumptions {
    fn default() -> Self {
        let env = |k: &str, d: f64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        Self {
            base_tokens: env("CASPER_SELFPLAY_BASE_TOKENS", 40_000.0),
            base_seconds: env("CASPER_SELFPLAY_BASE_SECONDS", 30.0),
            saving: env("CASPER_SELFPLAY_SAVING", 0.5),
            weight: env("CASPER_SELFPLAY_WEIGHT", 0.25),
        }
    }
}

fn plural(noun: &str) -> String {
    if noun.ends_with('s') { noun.to_string() } else { format!("{noun}s") }
}

/// Does `text` contain `answer` as a whole token (numbers not inside other numbers)?
pub fn carries(text: &str, answer: &str) -> bool {
    let answer = answer.trim();
    if answer.is_empty() {
        return false;
    }
    let lower = text.to_lowercase();
    let needle = answer.to_lowercase();
    let mut from = 0;
    while let Some(pos) = lower[from..].find(&needle) {
        let start = from + pos;
        let end = start + needle.len();
        // A number inside a longer number (`3` in `2023`, `1.5` in `41.5`, `1` in
        // `1,200`) does not count; a full stop after it does not make it a decimal.
        let mut back = lower[..start].chars().rev();
        let (b1, b2) = (back.next(), back.next());
        let mut fwd = lower[end..].chars();
        let (a1, a2) = (fwd.next(), fwd.next());
        let digit = |c: Option<char>| c.is_some_and(|c| c.is_ascii_digit());
        let sep = |c: Option<char>| matches!(c, Some('.') | Some(','));
        let joined_before = digit(b1) || (sep(b1) && digit(b2));
        let joined_after = digit(a1) || (sep(a1) && digit(a2));
        if !joined_before && !joined_after {
            return true;
        }
        from = end;
    }
    false
}

/// Questions about the data, with exact answers.
pub fn questions(d: &Digest, n: usize, rng: &mut Rng) -> Vec<Question> {
    let rec = plural(&d.record_noun);
    let grp = d.group_noun.clone();
    let named: Vec<(&String, &crate::digest::GroupFacts)> = d.groups.iter().filter(|(_, g)| g.total > 0).collect();
    let name = |key: &str| d.groups.get(key).and_then(|g| g.name.clone()).unwrap_or_else(|| key.to_string());
    let low: Vec<(&String, &String, &crate::digest::FilterFacts)> = d
        .filters
        .iter()
        .flat_map(|(f, vs)| vs.iter().map(move |(v, x)| (f, v, x)))
        .filter(|(_, _, x)| x.total > 0)
        .collect();
    let mut out = Vec::new();
    let mut attempts = 0;
    while out.len() < n && attempts < n * 20 {
        attempts += 1;
        let pick = rng.below(9);
        let q = match pick {
            0 | 1 => {
                let Some((key, g)) = rng.pick(&named).copied() else {
                    continue;
                };
                let years: Vec<(&String, &u64)> = g.by_year.iter().collect();
                let Some((y, c)) = rng.pick(&years).copied() else {
                    continue;
                };
                let phrasing = [
                    format!("How many {rec} did {} have in {y}?", name(key)),
                    format!("In {y}, how many {rec} were logged for {}?", name(key)),
                    format!("Count the {rec} for {} during {y}.", name(key)),
                ];
                Question {
                    kind: "count_group_year",
                    question: rng.pick(&phrasing).unwrap().clone(),
                    answer: number(*c as f64),
                }
            }
            2 => {
                let Some((f, v, x)) = rng.pick(&low).copied() else {
                    continue;
                };
                let years: Vec<(&String, &u64)> = x.by_year.iter().collect();
                let Some((y, c)) = rng.pick(&years).copied() else {
                    continue;
                };
                let phrasing = [
                    format!("How many {v} {rec} were there in {y}?"),
                    format!("In {y}, how many records had {f} {v}?"),
                ];
                Question {
                    kind: "count_filter_year",
                    question: rng.pick(&phrasing).unwrap().clone(),
                    answer: number(*c as f64),
                }
            }
            3 => {
                let Some((f, v, x)) = rng.pick(&low).copied() else {
                    continue;
                };
                let years: Vec<&String> = x.top_groups_by_year.keys().collect();
                let Some(y) = rng.pick(&years).copied() else {
                    continue;
                };
                let top = &x.top_groups_by_year[y];
                if top.len() >= 2 && top[0].1 == top[1].1 || top.is_empty() {
                    continue;
                }
                let _ = f;
                Question {
                    kind: "top_filter_year",
                    question: format!("Which {grp} had the most {v} {rec} in {y}?"),
                    answer: top[0].0.clone(),
                }
            }
            4 => {
                let years: Vec<(&String, &crate::digest::YearFacts)> = d.years.iter().collect();
                let Some((y, yf)) = rng.pick(&years).copied() else {
                    continue;
                };
                if yf.top_groups.len() < 2 || yf.top_groups[0].1 == yf.top_groups[1].1 {
                    continue;
                }
                Question {
                    kind: "top_year",
                    question: format!("Which {grp} had the most {rec} in {y}?"),
                    answer: yf.top_groups[0].0.clone(),
                }
            }
            5 => {
                let Some(field) = rng.pick(&d.numeric).cloned() else {
                    continue;
                };
                let Some((key, g)) = rng.pick(&named).copied() else {
                    continue;
                };
                let Some(s) = g.sums.get(&field) else {
                    continue;
                };
                let years: Vec<(&String, &f64)> = s.by_year.iter().collect();
                let Some((y, v)) = rng.pick(&years).copied() else {
                    continue;
                };
                Question {
                    kind: "sum_group_year",
                    question: format!("What was the total {field} for {} in {y}?", name(key)),
                    answer: number(*v),
                }
            }
            6 => {
                let Some((key, g)) = rng.pick(&named).copied() else {
                    continue;
                };
                let Some((id, _)) = &g.latest else { continue };
                Question {
                    kind: "latest_group",
                    question: format!("What is the most recent {} for {}?", d.record_noun, name(key)),
                    answer: id.clone(),
                }
            }
            7 => {
                let fields: Vec<(&String, &u64)> = d.distinct.iter().filter(|(f, _)| f.as_str() != "_kind").collect();
                let Some((field, n)) = rng.pick(&fields).copied() else {
                    continue;
                };
                let words = field.replace("[]", "").replace(['.', '_'], " ");
                let last = words.split(' ').next_back().unwrap_or(&words).to_string();
                Question {
                    kind: "distinct",
                    question: format!("How many different {} are there?", plural(&last)),
                    answer: number(*n as f64),
                }
            }
            _ => {
                let (Some((k1, g1)), Some((k2, g2))) = (rng.pick(&named).copied(), rng.pick(&named).copied()) else {
                    continue;
                };
                if k1 == k2 || g1.total == g2.total {
                    continue;
                }
                let winner = if g1.total > g2.total { k1 } else { k2 };
                Question {
                    kind: "compare",
                    question: format!("Did {} or {} have more {rec} in total?", name(k1), name(k2)),
                    answer: winner.clone(),
                }
            }
        };
        out.push(q);
    }
    out
}

#[derive(Debug, Default, Serialize)]
pub struct ArmScore {
    pub arm: String,
    pub available: usize,
    pub carried: usize,
    pub mean_reward: f64,
    pub mean_tokens: f64,
    pub mean_lookup_us: f64,
}

/// Score every digest-backed arm on generated questions and teach `policy`.
pub fn train(d: &Digest, policy: &mut Policy, n: usize, seed: u64, a: Assumptions, w: Weights) -> Vec<ArmScore> {
    let mut rng = Rng::new(seed);
    let mut scores: Vec<ArmScore> = ["none", "answer", "entity", "breakdown", "nudge"]
        .iter()
        .map(|arm| ArmScore { arm: arm.to_string(), ..Default::default() })
        .collect();
    let mut no_probe = |_: &str, _: serde_json::Value| None;
    for q in questions(d, n, &mut rng) {
        let p = parse(&q.question, d);
        let answer = arms::answer(d, &p);
        let x = features(&p, d, answer.is_some());
        for s in scores.iter_mut() {
            let started = std::time::Instant::now();
            let hint = if s.arm == "none" { None } else { arms::hint(&s.arm, &q.question, d, &p, &mut no_probe) };
            let lookup_us = started.elapsed().as_micros() as f64;
            if s.arm != "none" && hint.is_none() {
                continue;
            }
            let hint_tokens = hint.as_deref().map(tokens).unwrap_or(0) as f64;
            let carried = hint.as_deref().is_some_and(|h| carries(h, &q.answer));
            let factor = if carried { 1.0 - a.saving } else { 1.0 };
            let reward = w.reward(a.base_tokens * factor + hint_tokens, a.base_seconds * factor, lookup_us / 1000.0);
            policy.update(&s.arm, &x, reward, a.weight);
            s.available += 1;
            s.carried += usize::from(carried);
            s.mean_reward += reward;
            s.mean_tokens += hint_tokens;
            s.mean_lookup_us += lookup_us;
        }
    }
    for s in &mut scores {
        let n = s.available.max(1) as f64;
        s.mean_reward /= n;
        s.mean_tokens /= n;
        s.mean_lookup_us /= n;
    }
    scores
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carries_whole_numbers_only() {
        assert!(carries("2023: 12 records", "12"));
        assert!(!carries("in 2012 there were 3", "12"));
        assert!(carries("Hall C (HSL-C02) 82", "HSL-C02"));
        assert!(carries("total 1,234.50.", "1,234.50"));
        assert!(!carries("total 41.5", "1.5"));
    }
}
