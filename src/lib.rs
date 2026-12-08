//! Casper: a learned router between an agent and its data index.
//!
//! For each question the agent receives, Casper reads the question against a
//! digest of the index, picks one hint strategy (an "arm") with a contextual
//! bandit, and attaches the hint to what the agent already gets. After the
//! run it learns from what the answer cost: tokens, seconds and lookup time.
//! It works like Bao (Marcus et al., SIGMOD 2021) for query optimizers: it
//! steers the existing decision maker instead of replacing it.
//!
//! Integration with an agent and Leviathan needs no change to Leviathan:
//! `casper-shim` stands in for the `leviathan` binary, proxies `leviathan mcp`,
//! and adds a `hint` to the search the agent makes for each new message
//! (marked `"origin": "recall"`). See README.md.

pub mod arms;
pub mod cube;
pub mod cube2;
pub mod digest;
pub mod exact;
pub mod extra;
pub mod features;
pub mod linalg;
pub mod policy;
pub mod proxy;
pub mod question;
pub mod rng;
pub mod selfplay;
pub mod state;
pub mod store;
pub mod text;
pub mod v3;

use std::sync::OnceLock;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::digest::Digest;
use crate::policy::{ARMS, Policy};
use crate::rng::Rng;

/// Casper v2 behaviour (C6): wider parsing, exact answers, the digest tool.
/// Off unless `CASPER_C6=1`, so earlier conditions stay as they were.
pub fn v2() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("CASPER_C6").is_ok_and(|v| v == "1"))
}

/// How Casper behaves for a run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Mode {
    /// Pass everything through and record timings; no hints.
    Observe,
    /// Choose with exploration, and learn from rewards.
    Learn,
    /// Choose the best known arm; do not learn.
    Frozen,
    /// Always use this arm (for oracle runs).
    Force(String),
}

impl Mode {
    pub fn parse(raw: &str) -> Result<Mode, String> {
        match raw.trim() {
            "" | "observe" | "off" => Ok(Mode::Observe),
            "learn" => Ok(Mode::Learn),
            "frozen" => Ok(Mode::Frozen),
            other => match other.strip_prefix("force:") {
                Some(arm) if ARMS.contains(&arm) => Ok(Mode::Force(arm.to_string())),
                _ => Err(format!(
                    "unknown CASPER_MODE {other:?}; use observe, learn, frozen or force:<{}>",
                    ARMS.join("|")
                )),
            },
        }
    }

    pub fn from_env() -> Mode {
        Mode::parse(&std::env::var("CASPER_MODE").unwrap_or_default()).unwrap_or(Mode::Observe)
    }
}

/// One routing decision.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Decision {
    pub question: String,
    pub arm: String,
    pub hint: Option<String>,
    pub hint_tokens: u64,
    pub features: Vec<f64>,
    pub available: Vec<String>,
    pub scores: Vec<(String, f64)>,
    /// Parsing, features and choosing (microseconds).
    pub decide_us: u64,
    /// Building the chosen hint from the digest (microseconds).
    pub lookup_us: u64,
    /// Live Leviathan calls the hint needed (microseconds).
    pub probe_us: u64,
    pub parsed: ParsedSummary,
    /// v2: the reply when Casper answers the message itself.
    #[serde(default)]
    pub direct: Option<String>,
}

/// What Casper reads from a question: the parse, an exact answer if the
/// digest determines one, the `answer` hint, and the policy's features.
pub struct Context {
    pub parsed: question::Parsed,
    pub exact: Option<exact::Exact>,
    pub answer: Option<String>,
    pub x: Vec<f64>,
}

pub fn context(question: &str, digest: &Digest) -> Context {
    let parsed = question::parse(question, digest);
    let exact = if v2() { exact::exact(digest, &parsed) } else { None };
    // With an exact answer, the hint is that answer alone: other facts the
    // question touches can only distract.
    let answer = match &exact {
        Some(e) => Some(e.text.clone()),
        None => arms::answer(digest, &parsed),
    };
    let x = features::features(&parsed, digest, answer.is_some());
    Context { parsed, exact, answer, x }
}

/// The reply Casper gives when it answers the message itself, from
/// `CASPER_DIRECT_TEMPLATE` (`{text}` and `{value}`).
pub fn direct_reply(e: &exact::Exact) -> String {
    let template = std::env::var("CASPER_DIRECT_TEMPLATE").unwrap_or_else(|_| "{text}".into());
    template.replace("\\n", "\n").replace("{text}", &e.text).replace("{value}", &e.value)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ParsedSummary {
    pub groups: Vec<String>,
    pub filters: Vec<(String, String)>,
    pub years: Vec<String>,
    pub numeric: Vec<String>,
    pub intents: Vec<String>,
}

/// Decide which hint to give for `question`.
pub fn decide(
    question: &str,
    digest: &Digest,
    policy: &Policy,
    mode: &Mode,
    rng: &mut Rng,
    probe: &mut arms::Probe<'_>,
) -> Decision {
    let started = Instant::now();
    let Context { parsed, exact, answer, x } = context(question, digest);
    let direct_on = v2() && std::env::var("CASPER_DIRECT").is_ok_and(|v| v == "1");
    let mut available: Vec<&str> = vec!["none", "nudge"];
    if answer.is_some() {
        available.push("answer");
        if v2() {
            available.push("answer_exact");
        }
    }
    if !parsed.groups.is_empty() {
        available.extend(["entity", "scoped"]);
    }
    if !parsed.filters.is_empty() || !parsed.years.is_empty() {
        available.push("breakdown");
    }
    let (arm, scores) = match mode {
        Mode::Observe => ("none".to_string(), Vec::new()),
        // The digest determines the answer: reply with it (not a bandit arm).
        _ if direct_on && exact.is_some() => ("direct".to_string(), Vec::new()),
        Mode::Force(a) => (if available.contains(&a.as_str()) { a.clone() } else { "none".to_string() }, Vec::new()),
        Mode::Learn => policy.choose(&x, &available, rng, true),
        Mode::Frozen => policy.choose(&x, &available, rng, false),
    };
    let decide_us = started.elapsed().as_micros() as u64;
    let built = Instant::now();
    let mut probe_us = 0;
    let hint = match arm.as_str() {
        "answer" | "direct" => answer,
        "answer_exact" => answer.map(|a| format!("{a}\n{}", arms::TRUST)),
        "scoped" => {
            let t = Instant::now();
            let h = arms::hint(&arm, question, digest, &parsed, probe);
            probe_us = t.elapsed().as_micros() as u64;
            h
        }
        other => arms::hint(other, question, digest, &parsed, probe),
    };
    let lookup_us = (built.elapsed().as_micros() as u64).saturating_sub(probe_us);
    let direct = if arm == "direct" { exact.as_ref().map(direct_reply) } else { None };
    let i = &parsed.intents;
    let intents: Vec<String> = [
        ("count", i.count),
        ("top", i.top),
        ("sum", i.sum),
        ("latest", i.latest),
        ("distinct", i.distinct),
        ("compare", i.compare),
    ]
    .iter()
    .filter(|(_, on)| *on)
    .map(|(n, _)| n.to_string())
    .collect();
    Decision {
        question: question.to_string(),
        hint_tokens: hint.as_deref().map(text::tokens).unwrap_or(0),
        hint,
        arm,
        features: x,
        available: available.iter().map(|s| s.to_string()).collect(),
        scores,
        decide_us,
        lookup_us,
        probe_us,
        direct,
        parsed: ParsedSummary {
            groups: parsed.groups,
            filters: parsed.filters,
            years: parsed.years,
            numeric: parsed.numeric,
            intents,
        },
    }
}

/// What a run cost, turned into a reward (higher is better).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Weights {
    /// Tokens per unit of cost.
    pub tokens: f64,
    /// Seconds per unit of cost.
    pub seconds: f64,
    /// Lookup milliseconds per unit of cost.
    pub lookup_ms: f64,
    /// Model calls per unit of cost (0: not counted).
    pub requests: f64,
}

impl Default for Weights {
    fn default() -> Self {
        let env = |k: &str, d: f64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        Self {
            tokens: env("CASPER_W_TOKENS", 10_000.0),
            seconds: env("CASPER_W_SECONDS", 30.0),
            lookup_ms: env("CASPER_W_LOOKUP_MS", 1_000.0),
            requests: env("CASPER_W_REQUESTS", 0.0),
        }
    }
}

impl Weights {
    pub fn reward(&self, tokens: f64, seconds: f64, lookup_ms: f64) -> f64 {
        -(tokens / self.tokens + seconds / self.seconds + lookup_ms / self.lookup_ms)
    }

    /// With model calls counted too (when `requests` is set).
    pub fn reward_with(&self, tokens: f64, seconds: f64, lookup_ms: f64, requests: f64) -> f64 {
        let calls = if self.requests > 0.0 { requests / self.requests } else { 0.0 };
        self.reward(tokens, seconds, lookup_ms) - calls
    }
}
