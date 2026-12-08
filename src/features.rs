//! The context the policy sees: what the question asks and names, and the
//! shape of the data. Deliberately free of dataset-specific words, so what
//! is learned on one dataset carries to another.

use crate::digest::Digest;
use crate::question::Parsed;

pub const DIM: usize = 16;

pub const NAMES: [&str; DIM] = [
    "bias",
    "count",
    "top",
    "sum",
    "latest",
    "distinct",
    "compare",
    "group",
    "groups2",
    "filter",
    "year",
    "numeric",
    "answer_ready",
    "log_records",
    "kinds",
    "length",
];

pub fn features(p: &Parsed, digest: &Digest, answer_ready: bool) -> Vec<f64> {
    let b = |v: bool| if v { 1.0 } else { 0.0 };
    vec![
        1.0,
        b(p.intents.count),
        b(p.intents.top),
        b(p.intents.sum),
        b(p.intents.latest),
        b(p.intents.distinct),
        b(p.intents.compare),
        b(!p.groups.is_empty()),
        b(p.groups.len() >= 2),
        b(!p.filters.is_empty()),
        b(!p.years.is_empty()),
        b(!p.numeric.is_empty()),
        b(answer_ready),
        (digest.records.max(1) as f64).log10() / 7.0,
        b(digest.kinds.len() > 1),
        (p.words as f64 / 30.0).min(1.5),
    ]
}
