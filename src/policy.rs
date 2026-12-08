//! Which hint to give: a contextual bandit with linear Thompson sampling.
//!
//! Each arm (hint strategy) keeps a Bayesian linear model of the reward it
//! earns for a question's features: `A = λI + Σ w x xᵀ`, `b = Σ w r x`. To
//! choose, every available arm draws its weights from `N(A⁻¹b, v² A⁻¹)`
//! and the best draw wins, so arms Casper is unsure about still get tried
//! (Bao's approach, with a model small enough to update after every run).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::linalg::{backward, cholesky, dot, solve};
use crate::rng::Rng;

/// Every hint strategy Casper knows, in a fixed order.
pub const ARMS: [&str; 7] = ["none", "answer", "entity", "scoped", "breakdown", "nudge", "answer_exact"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArmModel {
    pub a: Vec<f64>,
    pub b: Vec<f64>,
    /// Weighted observations seen.
    pub n: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Policy {
    pub d: usize,
    pub lambda: f64,
    /// Exploration scale.
    pub v: f64,
    pub arms: BTreeMap<String, ArmModel>,
    pub updates: u64,
    /// What an arm is expected to earn before any evidence: a typical run's
    /// reward. Starting at 0 would make every untried arm look best, since
    /// rewards are costs (negative).
    #[serde(default = "default_r0")]
    pub r0: f64,
}

fn default_r0() -> f64 {
    std::env::var("CASPER_PRIOR_REWARD").ok().and_then(|v| v.parse().ok()).unwrap_or(-5.0)
}

impl Policy {
    pub fn new(d: usize) -> Self {
        let lambda = 1.0;
        let r0 = default_r0();
        let mut arms = BTreeMap::new();
        for arm in ARMS {
            let mut a = vec![0.0; d * d];
            for i in 0..d {
                a[i * d + i] = lambda;
            }
            // Feature 0 is the bias (always 1): the prior mean is r0.
            let mut b = vec![0.0; d];
            b[0] = lambda * r0;
            arms.insert(arm.to_string(), ArmModel { a, b, n: 0.0 });
        }
        Self { d, lambda, v: 0.6, arms, updates: 0, r0 }
    }

    fn model(&self, arm: &str) -> &ArmModel {
        self.arms.get(arm).unwrap_or_else(|| panic!("unknown arm {arm}"))
    }

    /// The expected reward of `arm` for features `x`.
    pub fn mean(&self, arm: &str, x: &[f64]) -> f64 {
        let m = self.model(arm);
        match cholesky(&m.a, self.d) {
            Some(l) => dot(&solve(&l, self.d, &m.b), x),
            None => 0.0,
        }
    }

    /// One Thompson draw of `arm`'s reward for `x`.
    pub fn sample(&self, arm: &str, x: &[f64], rng: &mut Rng) -> f64 {
        let m = self.model(arm);
        let Some(l) = cholesky(&m.a, self.d) else {
            return 0.0;
        };
        let mu = solve(&l, self.d, &m.b);
        // θ = μ + v L⁻ᵀ z has covariance v² A⁻¹.
        let z: Vec<f64> = (0..self.d).map(|_| rng.normal()).collect();
        let noise = backward(&l, self.d, &z);
        let theta: Vec<f64> = mu.iter().zip(&noise).map(|(m, n)| m + self.v * n).collect();
        dot(&theta, x)
    }

    /// Pick among `available` arms: a Thompson draw when exploring, the best
    /// mean otherwise. Returns the arm and every arm's score.
    pub fn choose(&self, x: &[f64], available: &[&str], rng: &mut Rng, explore: bool) -> (String, Vec<(String, f64)>) {
        let scores: Vec<(String, f64)> = available
            .iter()
            .map(|arm| {
                let s = if explore { self.sample(arm, x, rng) } else { self.mean(arm, x) };
                (arm.to_string(), s)
            })
            .collect();
        let best = scores
            .iter()
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .map(|(a, _)| a.clone())
            .unwrap_or_else(|| "none".to_string());
        (best, scores)
    }

    /// Learn that `arm` earned `reward` for `x` (with `weight`).
    pub fn update(&mut self, arm: &str, x: &[f64], reward: f64, weight: f64) {
        let d = self.d;
        let m = self.arms.get_mut(arm).unwrap_or_else(|| panic!("unknown arm {arm}"));
        for i in 0..d {
            for j in 0..d {
                m.a[i * d + j] += weight * x[i] * x[j];
            }
            m.b[i] += weight * reward * x[i];
        }
        m.n += weight;
        self.updates += 1;
    }

    /// Add another policy's evidence (its `A - λI` and `b`) scaled by `weight`.
    pub fn absorb(&mut self, other: &Policy, weight: f64) {
        assert_eq!(self.d, other.d, "policies of different dimensions");
        let d = self.d;
        for (arm, theirs) in &other.arms {
            let Some(mine) = self.arms.get_mut(arm) else {
                continue;
            };
            for i in 0..d {
                for j in 0..d {
                    let prior = if i == j { other.lambda } else { 0.0 };
                    mine.a[i * d + j] += weight * (theirs.a[i * d + j] - prior);
                }
                let prior = if i == 0 { other.lambda * other.r0 } else { 0.0 };
                mine.b[i] += weight * (theirs.b[i] - prior);
            }
            mine.n += weight * theirs.n;
        }
    }

    pub fn load(path: &std::path::Path, d: usize) -> Self {
        let mut p = std::fs::read_to_string(path)
            .ok()
            .and_then(|t| serde_json::from_str::<Policy>(&t).ok())
            .filter(|p| p.d == d)
            .unwrap_or_else(|| Policy::new(d));
        // Arms added since the policy was saved start from the prior.
        let fresh = Policy::new(d);
        for (arm, m) in fresh.arms {
            p.arms.entry(arm).or_insert(m);
        }
        p
    }

    pub fn has(&self, arm: &str) -> bool {
        self.arms.contains_key(arm)
    }

    pub fn save(&self, path: &std::path::Path) -> std::io::Result<()> {
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec(self)?)?;
        std::fs::rename(tmp, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn learns_which_arm_pays_for_which_context() {
        let mut p = Policy::new(3);
        let mut rng = Rng::new(1);
        // Context [1, 1, 0]: "answer" is cheap. Context [1, 0, 1]: "none" is.
        for _ in 0..200 {
            let a = [1.0, 1.0, 0.0];
            let b = [1.0, 0.0, 1.0];
            let (arm, _) = p.choose(&a, &["none", "answer"], &mut rng, true);
            p.update(&arm, &a, if arm == "answer" { -1.0 } else { -5.0 }, 1.0);
            let (arm, _) = p.choose(&b, &["none", "answer"], &mut rng, true);
            p.update(&arm, &b, if arm == "none" { -1.0 } else { -5.0 }, 1.0);
        }
        assert_eq!(p.choose(&[1.0, 1.0, 0.0], &["none", "answer"], &mut rng, false).0, "answer");
        assert_eq!(p.choose(&[1.0, 0.0, 1.0], &["none", "answer"], &mut rng, false).0, "none");
    }

    #[test]
    fn untried_arms_expect_a_typical_cost_not_zero() {
        let mut p = Policy::new(2);
        p.r0 = -5.0;
        let fresh = Policy::new(2);
        assert!((fresh.mean("scoped", &[1.0, 0.0]) - fresh.r0).abs() < 1e-9);
        for _ in 0..30 {
            p.update("answer", &[1.0, 1.0], -2.0, 1.0);
        }
        let mut rng = Rng::new(3);
        let (best, _) =
            Policy { arms: p.arms.clone(), ..fresh }.choose(&[1.0, 1.0], &["answer", "scoped"], &mut rng, false);
        assert_eq!(best, "answer", "a known good arm beats an untried one");
    }

    #[test]
    fn absorbing_a_prior_carries_its_preferences() {
        let mut prior = Policy::new(2);
        for _ in 0..50 {
            prior.update("answer", &[1.0, 1.0], -1.0, 1.0);
            prior.update("none", &[1.0, 1.0], -4.0, 1.0);
        }
        let mut fresh = Policy::new(2);
        fresh.absorb(&prior, 1.0);
        assert!(fresh.mean("answer", &[1.0, 1.0]) > fresh.mean("none", &[1.0, 1.0]));
    }
}
