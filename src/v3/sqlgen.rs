//! Any request as SQL for the source database: the fallback for what the
//! cube does not hold, the range edges of partial answers, record lookups,
//! and the answer key for self-tests.

use serde_json::{Value, json};

use super::dialect::{Dialect, Select, Ty, after_prefix};
use super::request::Req;
use super::source::Conn;
use super::{Config, Field, KindMap};

/// One side of an interval: (value, inclusive).
pub type Bound = Option<(f64, bool)>;

/// SQL pieces for one kind.
pub struct Ctx<'a> {
    pub cfg: &'a Config,
    pub k: &'a KindMap,
    pub d: Dialect,
    /// Joins the query needs.
    joins: Vec<usize>,
    /// Rows to read instead of the kind's table (a subquery with its columns).
    pub base: Option<String>,
}

impl<'a> Ctx<'a> {
    pub fn new(cfg: &'a Config, k: &'a KindMap, d: Dialect) -> Ctx<'a> {
        Ctx { cfg, k, d, joins: Vec::new(), base: None }
    }

    /// Casper's aliases (`casper_t`, `casper_j0`) also mark its own queries
    /// in the database's query history.
    pub fn col(&self, c: &str) -> String {
        format!("casper_t.{}", self.d.q(c))
    }

    /// A field as an expression and its type; None when the kind lacks it.
    pub fn expr(&mut self, name: &str) -> Option<(String, Ty)> {
        if name == "group" {
            let g = self.k.group.as_deref()?;
            let ty = self.cfg.column(&self.k.table, g).map_or(Ty::Text, |c| c.ty);
            return Some((self.col(g), ty));
        }
        match self.cfg.field(self.k, name) {
            Field::Col(c, ty) => Some((self.col(&c), ty)),
            Field::Joined(i, c, ty) => {
                if !self.joins.contains(&i) {
                    self.joins.push(i);
                }
                Some((format!("casper_j{i}.{}", self.d.q(&c)), ty))
            }
            Field::Derived(a, b) => {
                Some((format!("{} / NULLIF({}, 0)", self.d.real(&self.col(&a)), self.d.real(&self.col(&b))), Ty::Float))
            }
            Field::Missing => None,
        }
    }

    pub fn from(&self) -> String {
        let mut s = match &self.base {
            Some(b) => format!("({b}) casper_t"),
            None => format!("{} casper_t", self.d.table(&self.k.table)),
        };
        for &i in &self.joins {
            let j = &self.cfg.joins[i];
            s.push_str(&format!(
                " LEFT JOIN {} casper_j{i} ON {} = casper_j{i}.{}",
                self.d.table(&j.table),
                self.col(&j.on),
                self.d.q(&j.key)
            ));
        }
        s
    }

    /// `expr` equals one of `vals` (numbers compared as numbers when the column is numeric).
    pub fn equals(&self, expr: &str, ty: Ty, vals: &[String]) -> String {
        if vals.is_empty() {
            return "1 = 0".into();
        }
        let nums: Option<Vec<f64>> = vals.iter().map(|v| v.trim().parse::<f64>().ok()).collect();
        let list = match (ty.numeric(), nums) {
            (true, Some(ns)) => ns.iter().map(|x| self.d.number(*x)).collect::<Vec<_>>().join(", "),
            (true, None) => return "1 = 0".into(),
            _ => vals.iter().map(|v| self.d.string(v)).collect::<Vec<_>>().join(", "),
        };
        let e = if ty == Ty::Text || ty.numeric() { expr.to_string() } else { self.d.text(expr) };
        if vals.len() == 1 { format!("{e} = {list}") } else { format!("{e} IN ({list})") }
    }

    /// The request's conditions (without the numeric ones on `skip_field`).
    pub fn conditions(&mut self, r: &Req, skip_field: Option<&str>) -> Result<Vec<String>, String> {
        let mut wh = Vec::new();
        for (f, vals) in &r.wh {
            match self.expr(f) {
                Some((e, ty)) => wh.push(self.equals(&e, ty, vals)),
                None => wh.push("1 = 0".into()),
            }
        }
        for (f, op, x) in &r.nums {
            if Some(f.as_str()) == skip_field {
                continue;
            }
            let (e, ty) = self.expr(f).ok_or(format!("{} has no field {f}", self.k.name))?;
            let e = if ty.numeric() { e } else { self.d.real(&e) };
            let op = if op == "!=" { "<>" } else { op.as_str() };
            wh.push(format!("{e} {op} {}", self.d.number(*x)));
        }
        if let Some(g) = &r.group {
            let (e, ty) = self.expr("group").ok_or(format!("{} has no group column", self.k.name))?;
            wh.push(self.equals(&e, ty, std::slice::from_ref(g)));
        }
        if let Some((lo, hi)) = r.groups_between {
            let (e, ty) = self.expr("group").ok_or(format!("{} has no group column", self.k.name))?;
            let e = if ty.numeric() { e } else { self.d.real(&e) };
            wh.push(format!("{e} BETWEEN {} AND {}", self.d.number(lo), self.d.number(hi)));
        }
        let dty = self.cfg.date_ty(self.k);
        if (r.since.is_some() || r.until.is_some()) && self.k.date.is_none() {
            return Err(format!("{} has no date column", self.k.name));
        }
        let date = self.col(self.k.date.as_deref().unwrap_or_default());
        if let Some(s) = &r.since {
            wh.push(format!("{date} >= {}", self.d.day_literal(&pad_day(s), dty)));
        }
        if let Some(u) = &r.until {
            let next = after_prefix(u).ok_or(format!("cannot read until {u}"))?;
            wh.push(format!("{date} < {}", self.d.day_literal(&next, dty)));
        }
        if let Some((a, b)) = r.id_range {
            let id = self.k.id.as_deref().ok_or(format!("{} has no numeric id", self.k.name))?;
            wh.push(format!("{} BETWEEN {a} AND {b}", self.col(id)));
        }
        Ok(wh)
    }

    fn metric(&mut self, r: &Req) -> Result<String, String> {
        let field = |c: &mut Ctx, f: &Option<String>| -> Result<String, String> {
            let f = f.as_deref().ok_or("a field is required")?;
            let (e, _) = c.expr(f).ok_or(format!("{} has no field {f}", c.k.name))?;
            Ok(c.d.real(&e))
        };
        Ok(match r.metric.as_str() {
            "count" => "COUNT(*)".into(),
            "sum" => format!("SUM({})", field(self, &r.field)?),
            "avg" => format!("AVG({})", field(self, &r.field)?),
            "min" => format!("MIN({})", field(self, &r.field)?),
            "max" => format!("MAX({})", field(self, &r.field)?),
            "distinct" => {
                let f = r.field.as_deref().ok_or("distinct needs a field")?;
                format!("COUNT(DISTINCT {})", self.expr(f).ok_or(format!("{} has no field {f}", self.k.name))?.0)
            }
            "ratio" => {
                let (a, b) = (field(self, &r.field)?, field(self, &r.field2)?);
                format!("SUM({a}) / NULLIF(SUM({b}), 0)")
            }
            other => return Err(format!("{other} is not a single aggregate")),
        })
    }
}

/// `2024` -> `2024-01-01`, `2024-03` -> `2024-03-01`.
pub fn pad_day(s: &str) -> String {
    match s.len() {
        4 => format!("{s}-01-01"),
        7 => format!("{s}-01"),
        _ => s.chars().take(10).collect(),
    }
}

fn num(v: &super::source::Val) -> Value {
    v.f64().map_or(Value::Null, |x| json!(x))
}

/// The exact answer, from the database.
pub fn answer(cfg: &Config, conn: &mut dyn Conn, r: &Req) -> Result<Value, String> {
    let k = cfg.kind(&r.kind).ok_or(format!("unknown kind {}", r.kind))?;
    let mut c = Ctx::new(cfg, k, conn.dialect());
    if let Some(id) = &r.lookup {
        return lookup(cfg, conn, k, id);
    }
    if r.metric == "quantile" {
        return quantile(&mut c, conn, r);
    }
    let wh = c.conditions(r, None)?;
    let metric = c.metric(r)?;
    if let Some(by) = &r.by {
        let (key, _) = c.expr(by).ok_or(format!("{} has no field {by}", k.name))?;
        let mut wh = wh;
        wh.push(format!("{key} IS NOT NULL"));
        let key_text = c.d.text(&key);
        let sel = Select {
            cols: vec![format!("{key_text} AS k"), "COUNT(*) AS n".into(), format!("{metric} AS v")],
            from: c.from(),
            wh,
            group: vec![key_text],
            order: vec!["2 DESC".into(), "1".into()],
            limit: Some(r.limit as u64),
            offset: 0,
        };
        let rows = conn.query(&sel.render(c.d))?;
        let out: Vec<Value> = rows
            .iter()
            .map(|row| {
                let v = if r.metric == "count" || r.metric == "distinct" { json!(row[2].i64()) } else { num(&row[2]) };
                json!({"key": row[0].text(), "count": row[1].i64(), "value": v})
            })
            .collect();
        return Ok(json!({"covered": true, "rows": out}));
    }
    let sel = Select { cols: vec!["COUNT(*)".into(), metric], from: c.from(), wh, ..Default::default() };
    let rows = conn.query(&sel.render(c.d))?;
    let row = rows.first().ok_or("no result row")?;
    let v = if r.metric == "count" || r.metric == "distinct" { json!(row[1].i64()) } else { num(&row[1]) };
    Ok(json!({"covered": true, "value": v, "count": row[0].i64()}))
}

/// Nearest-rank quantile: the value at position ceil(q * n) of the sorted values.
fn quantile(c: &mut Ctx, conn: &mut dyn Conn, r: &Req) -> Result<Value, String> {
    if r.by.is_some() {
        return Err("a quantile per key is not supported; ask per key".into());
    }
    let f = r.field.as_deref().ok_or("quantile needs a field")?;
    let (e, ty) = c.expr(f).ok_or(format!("{} has no field {f}", c.k.name))?;
    let e = if ty.numeric() { e } else { c.d.real(&e) };
    let mut wh = c.conditions(r, None)?;
    wh.push(format!("{e} IS NOT NULL"));
    let count = Select { cols: vec!["COUNT(*)".into()], from: c.from(), wh: wh.clone(), ..Default::default() };
    let n = conn.query(&count.render(c.d))?.first().and_then(|row| row[0].i64()).unwrap_or(0);
    if n == 0 {
        return Ok(json!({"covered": true, "value": null, "count": 0}));
    }
    let rank = ((r.q * n as f64).ceil() as i64).max(1);
    let pick = Select {
        cols: vec![format!("{} AS v", c.d.real(&e))],
        from: c.from(),
        wh,
        order: vec!["1".into()],
        limit: Some(1),
        offset: (rank - 1) as u64,
        ..Default::default()
    };
    let v = conn.query(&pick.render(c.d))?.first().map(|row| num(&row[0])).unwrap_or(Value::Null);
    Ok(json!({"covered": true, "value": v, "count": n}))
}

/// One record by id, every column as text.
pub fn lookup(cfg: &Config, conn: &mut dyn Conn, k: &KindMap, id: &Value) -> Result<Value, String> {
    let idc = k.id.as_deref().ok_or(format!("{} has no id column", k.name))?;
    let c = Ctx::new(cfg, k, conn.dialect());
    let cols = cfg.tables.get(&k.table).ok_or(format!("no columns known for {}", k.table))?;
    let idv = match id {
        Value::Number(n) => c.d.number(n.as_f64().unwrap_or(0.0)),
        Value::String(s) => match cfg.column(&k.table, idc).map(|x| x.ty) {
            Some(t) if t.numeric() => s.parse::<f64>().map(|x| c.d.number(x)).map_err(|_| "id is a number")?,
            _ => c.d.string(s),
        },
        other => return Err(format!("cannot look up {other}")),
    };
    let sel = Select {
        cols: cols.iter().map(|col| c.d.text(&c.col(&col.name))).collect(),
        from: c.from(),
        wh: vec![format!("{} = {idv}", c.col(idc))],
        limit: Some(2),
        ..Default::default()
    };
    let rows = conn.query(&sel.render(c.d))?;
    let recs: Vec<Value> = rows
        .iter()
        .map(|row| Value::Object(cols.iter().zip(row).map(|(col, v)| (col.name.clone(), v.json())).collect()))
        .collect();
    Ok(match recs.len() {
        0 => json!({"covered": true, "found": false}),
        _ => json!({"covered": true, "found": true, "record": recs[0]}),
    })
}

/// Totals of every cube measure over the request's conditions plus `extra`
/// (range edges), in the cube's cell shape.
pub fn cell(
    cfg: &Config,
    conn: &mut dyn Conn,
    r: &Req,
    measures: &[String],
    skip_field: &str,
    extra: &[(Bound, Bound)],
) -> Result<Value, String> {
    let k = cfg.kind(&r.kind).ok_or(format!("unknown kind {}", r.kind))?;
    let mut c = Ctx::new(cfg, k, conn.dialect());
    let base = c.conditions(r, Some(skip_field))?;
    let (fe, fty) = c.expr(skip_field).ok_or(format!("{} has no field {skip_field}", k.name))?;
    let fe = if fty.numeric() { fe } else { c.d.real(&fe) };
    let mut cols = vec!["COUNT(*)".to_string()];
    for m in measures {
        match c.expr(m) {
            Some((e, _)) => {
                let e = c.d.real(&e);
                cols.extend([format!("COUNT({e})"), format!("SUM({e})"), format!("MIN({e})"), format!("MAX({e})")]);
            }
            None => cols.extend(["0".into(), "NULL".into(), "NULL".into(), "NULL".into()]),
        }
    }
    let (mut n, mut sum, mut min, mut max, mut has) = (
        0u64,
        vec![0.0; measures.len()],
        vec![f64::INFINITY; measures.len()],
        vec![f64::NEG_INFINITY; measures.len()],
        vec![0u64; measures.len()],
    );
    for (lo, hi) in extra {
        let mut wh = base.clone();
        if let Some((x, inc)) = lo {
            wh.push(format!("{fe} {} {}", if *inc { ">=" } else { ">" }, c.d.number(*x)));
        }
        if let Some((x, inc)) = hi {
            wh.push(format!("{fe} {} {}", if *inc { "<=" } else { "<" }, c.d.number(*x)));
        }
        let sel = Select { cols: cols.clone(), from: c.from(), wh, ..Default::default() };
        let rows = conn.query(&sel.render(c.d))?;
        let row = rows.first().ok_or("no result row")?;
        n += row[0].i64().unwrap_or(0) as u64;
        for i in 0..measures.len() {
            let b = 1 + 4 * i;
            has[i] += row[b].i64().unwrap_or(0) as u64;
            sum[i] += row[b + 1].f64().unwrap_or(0.0);
            if let Some(x) = row[b + 2].f64() {
                min[i] = min[i].min(x);
            }
            if let Some(x) = row[b + 3].f64() {
                max[i] = max[i].max(x);
            }
        }
    }
    let finite = |v: &[f64]| v.iter().map(|x| if x.is_finite() { json!(x) } else { Value::Null }).collect::<Vec<_>>();
    Ok(json!({"n": n, "sum": sum, "min": finite(&min), "max": finite(&max), "has": has}))
}
