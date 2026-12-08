//! A structured request, read once.
//!
//! ```json
//! {"kind": "trips", "metric": "avg", "field": "fare",
//!  "where": {"payment": "card"}, "numeric": ["distance>=2"],
//!  "group": "JFK Airport", "since": "2024-01", "until": "2024-03",
//!  "by": "payment", "limit": 5}
//! ```
//!
//! Metrics: count, sum, avg, min, max, distinct, ratio (`field`/`field2`
//! totals), quantile (`q`, with `"approx": true` for a bucket estimate).
//! `{"kind": "trips", "lookup": 123}` returns one record by id.

use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub struct Req {
    pub kind: String,
    pub metric: String,
    pub field: Option<String>,
    pub field2: Option<String>,
    pub q: f64,
    pub approx: bool,
    /// Field = any of the values.
    pub wh: Vec<(String, Vec<String>)>,
    /// Field, operator, number.
    pub nums: Vec<(String, String, f64)>,
    pub group: Option<String>,
    pub groups_between: Option<(f64, f64)>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub id_range: Option<(u64, u64)>,
    pub by: Option<String>,
    pub limit: usize,
    pub lookup: Option<Value>,
}

pub fn parse_cmp(s: &str) -> Option<(String, String, f64)> {
    for op in [">=", "<=", "!=", ">", "<", "="] {
        if let Some((f, x)) = s.split_once(op) {
            return Some((f.trim().to_string(), op.to_string(), x.trim().parse().ok()?));
        }
    }
    None
}

pub fn op_holds(y: f64, op: &str, x: f64) -> bool {
    match op {
        ">=" => y >= x,
        "<=" => y <= x,
        ">" => y > x,
        "<" => y < x,
        "!=" => y != x,
        _ => y == x,
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

impl Req {
    pub fn parse(q: &Value) -> Result<Req, String> {
        let kind = q["kind"].as_str().ok_or("a kind is required")?.to_string();
        let mut wh = Vec::new();
        if let Some(w) = q["where"].as_object() {
            for (f, v) in w {
                let vals = match v {
                    Value::Array(a) => a.iter().map(text).collect(),
                    other => vec![text(other)],
                };
                wh.push((f.clone(), vals));
            }
        }
        let mut nums = Vec::new();
        for c in q["numeric"].as_array().into_iter().flatten() {
            let s = c.as_str().ok_or("numeric conditions are strings like \"fare>=10\"")?;
            nums.push(parse_cmp(s).ok_or(format!("cannot read condition {s}"))?);
        }
        let pair = |k: &str| -> Option<(f64, f64)> {
            let a = q[k].as_array()?;
            Some((a.first()?.as_f64()?, a.get(1)?.as_f64()?))
        };
        let metric = q["metric"].as_str().unwrap_or("count").to_string();
        if !["count", "sum", "avg", "min", "max", "distinct", "ratio", "quantile"].contains(&metric.as_str()) {
            return Err(format!("unknown metric {metric}"));
        }
        let field = q["field"].as_str().map(String::from);
        if metric != "count" && field.is_none() {
            return Err(format!("{metric} needs a field"));
        }
        Ok(Req {
            kind,
            metric,
            field,
            field2: q["field2"].as_str().map(String::from),
            q: q["q"].as_f64().unwrap_or(0.5).clamp(0.0, 1.0),
            approx: q["approx"].as_bool().unwrap_or(false),
            wh,
            nums,
            group: q.get("group").filter(|v| !v.is_null()).map(text),
            groups_between: pair("groups_between"),
            since: q["since"].as_str().map(String::from),
            until: q["until"].as_str().map(String::from),
            id_range: pair("id_range").map(|(a, b)| (a as u64, b as u64)),
            by: q["by"].as_str().map(String::from),
            limit: q["limit"].as_u64().unwrap_or(8) as usize,
            lookup: q.get("lookup").filter(|v| !v.is_null()).cloned(),
        })
    }

    /// Fields the request reads (for checking them against the kind).
    pub fn fields(&self) -> Vec<&str> {
        let mut out: Vec<&str> = self.wh.iter().map(|(f, _)| f.as_str()).collect();
        out.extend(self.nums.iter().map(|(f, _, _)| f.as_str()));
        out.extend(self.field.as_deref());
        out.extend(self.field2.as_deref());
        if let Some(b) = self.by.as_deref().filter(|b| *b != "group") {
            out.push(b);
        }
        out
    }

    /// The request's shape: which parts it uses, without values (self-test
    /// results and miss counts are kept per shape).
    pub fn shape(&self) -> String {
        let mut parts = vec![self.metric.clone()];
        if self.approx {
            parts.push("approx".into());
        }
        if !self.wh.is_empty() {
            parts.push(format!("where{}", self.wh.len()));
        }
        if !self.nums.is_empty() {
            parts.push(format!("numeric{}", self.nums.len()));
        }
        if self.group.is_some() {
            parts.push("group".into());
        }
        if self.groups_between.is_some() {
            parts.push("groups_between".into());
        }
        if self.since.is_some() || self.until.is_some() {
            parts.push("dates".into());
        }
        if self.id_range.is_some() {
            parts.push("id_range".into());
        }
        if let Some(b) = &self.by {
            parts.push(if b == "group" { "by_group".into() } else { "by_field".into() });
        }
        parts.join("+")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_requests() {
        let r = Req::parse(&json!({"kind": "t", "metric": "avg", "field": "x", "where": {"a": ["1", 2]},
                                   "numeric": ["x>=2.5"], "since": "2024", "by": "group"}))
        .unwrap();
        assert_eq!(r.wh, vec![("a".into(), vec!["1".into(), "2".into()])]);
        assert_eq!(r.nums, vec![("x".into(), ">=".into(), 2.5)]);
        assert_eq!(r.shape(), "avg+where1+numeric1+dates+by_group");
        assert!(Req::parse(&json!({"kind": "t", "metric": "sum"})).is_err());
    }
}
