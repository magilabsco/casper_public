//! A language model proposes the questions people will ask, written as
//! requests. They are checked against the schema, then asked (self-test:
//! the source is the answer key) and their misses feed workload learning.
//!
//! The OpenRouter key comes from `OPENROUTER_API_KEY` or an env file; it is
//! never printed or written.

use serde_json::{Value, json};

use super::Config;
use super::request::Req;
use super::serve::describe;
use crate::cube::Cube;

pub const DEFAULT_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";

/// The key from the environment, or from `KEY=value` lines in `env_file`.
pub fn key(env_file: Option<&str>) -> Result<String, String> {
    if let Ok(k) = std::env::var("OPENROUTER_API_KEY")
        && !k.trim().is_empty()
        && k != "dummy"
    {
        return Ok(k);
    }
    let path = env_file.ok_or("set OPENROUTER_API_KEY or pass --env-file")?;
    let text = std::fs::read_to_string(path).map_err(|e| format!("read the env file: {}", e.kind()))?;
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("OPENROUTER_API_KEY="))
        .map(|v| v.trim().trim_matches('"').to_string())
        .find(|v| !v.is_empty())
        .ok_or("no OPENROUTER_API_KEY in the env file".into())
}

fn valid(cfg: &Config, q: &Value) -> Result<(), String> {
    let r = Req::parse(q)?;
    let k = cfg.kind(&r.kind).ok_or(format!("unknown kind {}", r.kind))?;
    for f in r.fields() {
        if f != "group" && cfg.field(k, f) == super::Field::Missing {
            return Err(format!("unknown field {f}"));
        }
    }
    Ok(())
}

/// Ask the model for `n` questions as requests; keep the valid ones.
pub fn generate(
    cfg: &Config,
    cube: Option<&Cube>,
    n: usize,
    model: &str,
    key: &str,
) -> Result<(Vec<Value>, Vec<String>), String> {
    let schema = describe(cfg, cube);
    let prompt = format!(
        "Here is a dataset an AI agent answers questions about:\n{schema}\n\n\
         Write {n} different questions an analyst, manager or operations agent would ask of it, each with the request \
         that answers it. Use only the kinds, fields and values above; dates within the data's days. Mix counts, totals, \
         averages, extremes, ratios, distinct counts, quantiles, filters, date ranges, groups, numeric ranges, breakdowns \
         (by) and record lookups by id. Reply with only a JSON array of objects {{\"question\": ..., \"request\": ...}}."
    );
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(std::time::Duration::from_secs(300)))
        .build()
        .into();
    let resp = agent
        .post("https://openrouter.ai/api/v1/chat/completions")
        .header("Authorization", format!("Bearer {key}"))
        .send_json(json!({"model": model, "temperature": 0.7,
                          "messages": [{"role": "system", "content": "You write precise JSON."},
                                       {"role": "user", "content": prompt}]}))
        .map_err(|e| format!("openrouter: {e}"))?;
    let status = resp.status().as_u16();
    let body: Value = resp.into_body().read_json().map_err(|e| format!("openrouter: {e}"))?;
    if status >= 400 {
        return Err(format!("openrouter ({status}): {}", body["error"]["message"].as_str().unwrap_or("error")));
    }
    let text = body["choices"][0]["message"]["content"].as_str().unwrap_or("");
    let (a, b) =
        (text.find('[').ok_or("no JSON array in the reply")?, text.rfind(']').ok_or("no JSON array in the reply")?);
    let items: Vec<Value> = serde_json::from_str(&text[a..=b]).map_err(|e| format!("reply: {e}"))?;
    let (mut keep, mut dropped) = (Vec::new(), Vec::new());
    for it in items {
        match valid(cfg, &it["request"]) {
            Ok(()) => keep.push(it),
            Err(e) => dropped.push(format!("{}: {e}", it["question"].as_str().unwrap_or("?"))),
        }
    }
    let path = cfg.state_dir().join("llm_requests.json");
    std::fs::write(&path, serde_json::to_vec_pretty(&keep).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    Ok((keep, dropped))
}
