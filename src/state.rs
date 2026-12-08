//! Casper's state folder for one index:
//!
//! ```text
//! digest.json        what Casper knows about the index
//! policy.json        the bandit
//! runs/<run>.json    one record per agent run (decisions, tool-call timings)
//! experience.jsonl   rewarded decisions, in order
//! ```

use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::Decision;
use crate::features::DIM;
use crate::policy::Policy;

pub struct State {
    pub dir: PathBuf,
}

/// One Leviathan tool call seen by the proxy.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolCall {
    pub tool: String,
    pub origin: String,
    pub ms: f64,
    pub bytes: u64,
}

/// Everything the proxy saw during one agent run.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub mode: String,
    pub index: String,
    pub records: u64,
    pub digest_load_ms: f64,
    pub decisions: Vec<Decision>,
    pub tool_calls: Vec<ToolCall>,
    /// Time spent inside Leviathan tool calls the agent made.
    pub leviathan_ms: f64,
}

impl RunRecord {
    /// Casper's lookup cost plus the agent's Leviathan calls, in ms.
    pub fn lookup_ms(&self) -> f64 {
        let casper: u64 = self.decisions.iter().map(|d| d.decide_us + d.lookup_us + d.probe_us).sum();
        casper as f64 / 1000.0 + self.leviathan_ms
    }
}

/// One rewarded decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Experience {
    pub run_id: String,
    pub arm: String,
    pub features: Vec<f64>,
    pub reward: f64,
    pub tokens: f64,
    pub seconds: f64,
    pub lookup_ms: f64,
    pub learned: bool,
    pub source: String,
}

impl State {
    pub fn open(dir: impl Into<PathBuf>) -> std::io::Result<State> {
        let dir = dir.into();
        std::fs::create_dir_all(dir.join("runs"))?;
        Ok(State { dir })
    }

    pub fn from_env() -> Option<State> {
        std::env::var_os("CASPER_STATE").and_then(|d| State::open(PathBuf::from(d)).ok())
    }

    pub fn digest_path(&self) -> PathBuf {
        self.dir.join("digest.json")
    }
    pub fn policy_path(&self) -> PathBuf {
        self.dir.join("policy.json")
    }
    pub fn run_path(&self, run: &str) -> PathBuf {
        self.dir.join("runs").join(format!("{}.json", run.replace(['/', '\\'], "_")))
    }

    pub fn policy(&self) -> Policy {
        Policy::load(&self.policy_path(), DIM)
    }

    pub fn save_run(&self, record: &RunRecord) -> std::io::Result<()> {
        std::fs::write(self.run_path(&record.run_id), serde_json::to_vec_pretty(record)?)
    }

    pub fn load_run(&self, run: &str) -> Result<RunRecord, String> {
        let path = self.run_path(run);
        let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
        serde_json::from_str(&text).map_err(|e| e.to_string())
    }

    pub fn append_experience(&self, e: &Experience) -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(self.dir.join("experience.jsonl"))?;
        writeln!(f, "{}", serde_json::to_string(e)?)
    }

    /// Run `f` holding an exclusive lock on the policy (parallel runs share it).
    pub fn with_policy_lock<T>(&self, f: impl FnOnce(&mut Policy) -> T) -> Result<T, String> {
        let lock = self.dir.join("policy.lock");
        let mut waited = 0;
        loop {
            match std::fs::OpenOptions::new().write(true).create_new(true).open(&lock) {
                Ok(_) => break,
                Err(_) if waited < 30_000 => {
                    std::thread::sleep(Duration::from_millis(20));
                    waited += 20;
                }
                Err(e) => return Err(format!("policy lock {}: {e}", lock.display())),
            }
        }
        let mut policy = self.policy();
        let out = f(&mut policy);
        let saved = policy.save(&self.policy_path());
        let _ = std::fs::remove_file(&lock);
        saved.map_err(|e| e.to_string())?;
        Ok(out)
    }
}
