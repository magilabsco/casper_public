//! Requests answered over the column store, on every core: the fallback and
//! answer key for file sources, with the same results the SQL would give.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use super::pack::{Lane, Lanes, Packed, scaled};
use super::{Col, Enc, NULL_CODE, ROW, Table, fmt_value, parse_time};
use crate::v3::dialect::{Ty, after_prefix};
use crate::v3::request::{Req, op_holds};
use crate::v3::sqlgen::pad_day;
use crate::v3::{Config, Field, KindMap};

/// The store's tables, open.
pub struct Stores {
    pub tables: HashMap<String, Table>,
}

impl Stores {
    pub fn open(cfg: &Config) -> Result<Stores, String> {
        let mut tables = HashMap::new();
        for f in &cfg.source.files {
            tables.insert(f.name.clone(), Table::open(&cfg.store_dir(&f.name))?);
        }
        Ok(Stores { tables })
    }

    pub fn table(&self, name: &str) -> Result<&Table, String> {
        self.tables.get(name).ok_or(format!("table {name} is not in the store"))
    }
}

type NumFn<'a> = Box<dyn Fn(usize) -> Option<f64> + Send + Sync + 'a>;
type KeyFn<'a> = Box<dyn Fn(usize) -> Option<u64> + Send + Sync + 'a>;

/// A field read row by row: as a number, as a key (dictionary code or the
/// number's bits) and keys back to text.
pub struct Acc<'a> {
    pub num: NumFn<'a>,
    pub key: KeyFn<'a>,
    /// Text keys: the dictionary.
    pub dict: Option<&'a [String]>,
    pub ty: Ty,
}

impl<'a> Acc<'a> {
    pub fn name(&self, k: u64) -> String {
        match self.dict {
            Some(d) => d[k as usize].clone(),
            None => fmt_value(f64::from_bits(k), self.ty),
        }
    }

    /// Keys whose text is one of `vals`.
    pub fn keys_of(&self, vals: &[String]) -> HashSet<u64> {
        match self.dict {
            Some(d) => d.iter().enumerate().filter(|(_, s)| vals.contains(s)).map(|(i, _)| i as u64).collect(),
            None => vals.iter().filter_map(|v| v.trim().parse::<f64>().ok()).map(|x| (x + 0.0).to_bits()).collect(),
        }
    }

    fn column(t: &'a Table, c: usize) -> Acc<'a> {
        let ty = t.ty(c);
        match &t.cols[c] {
            Col::Num(v) => {
                let s = v.slice();
                Acc {
                    num: Box::new(move |r| Some(s[r]).filter(|x| !x.is_nan())),
                    key: Box::new(move |r| Some(s[r]).filter(|x| !x.is_nan()).map(|x| (x + 0.0).to_bits())),
                    dict: None,
                    ty,
                }
            }
            Col::Text { codes, dict } => {
                let s = codes.slice();
                let parsed: Vec<Option<f64>> = dict.iter().map(|d| d.trim().parse().ok()).collect();
                Acc {
                    num: Box::new(move |r| if s[r] == NULL_CODE { None } else { parsed[s[r] as usize] }),
                    key: Box::new(move |r| (s[r] != NULL_CODE).then_some(s[r] as u64)),
                    dict: Some(dict),
                    ty,
                }
            }
            Col::Packed(p) => match &p.lanes {
                Lanes::U8(m) => Acc::packed(m.slice(), p, ty),
                Lanes::U16(m) => Acc::packed(m.slice(), p, ty),
                Lanes::U32(m) => Acc::packed(m.slice(), p, ty),
            },
        }
    }

    fn packed<T: Lane + PartialEq + 'a>(s: &'a [T], p: &'a Packed, ty: Ty) -> Acc<'a> {
        let code = move |r: usize| -> Option<usize> { (s[r] != T::NULL).then(|| s[r].idx()) };
        match &p.enc {
            Enc::Values { values, .. } => Acc {
                num: Box::new(move |r| code(r).map(|c| values[c])),
                key: Box::new(move |r| code(r).map(|c| values[c].to_bits())),
                dict: None,
                ty,
            },
            Enc::Scaled { decimals, base } => {
                let (d, b) = (*decimals, *base);
                Acc {
                    num: Box::new(move |r| code(r).map(|c| scaled(b, c as u32, d))),
                    key: Box::new(move |r| code(r).map(|c| scaled(b, c as u32, d).to_bits())),
                    dict: None,
                    ty,
                }
            }
            _ => {
                let parsed: Vec<Option<f64>> = p.dict.iter().map(|d| d.trim().parse().ok()).collect();
                Acc {
                    num: Box::new(move |r| code(r).and_then(|c| parsed[c])),
                    key: Box::new(move |r| code(r).map(|c| c as u64)),
                    dict: Some(&p.dict),
                    ty,
                }
            }
        }
    }

    fn row() -> Acc<'a> {
        Acc {
            num: Box::new(|r| Some(r as f64 + 1.0)),
            key: Box::new(|r| Some((r as f64 + 1.0).to_bits())),
            dict: None,
            ty: Ty::Int,
        }
    }
}

/// A kind's table and how to read its fields.
pub struct View<'a> {
    pub cfg: &'a Config,
    pub k: &'a KindMap,
    pub t: &'a Table,
    st: &'a Stores,
}

impl<'a> View<'a> {
    pub fn new(cfg: &'a Config, st: &'a Stores, kind: &str) -> Result<View<'a>, String> {
        let k = cfg.kind(kind).ok_or(format!("unknown kind {kind}"))?;
        Ok(View { cfg, k, t: st.table(&k.table)?, st })
    }

    pub fn rows(&self) -> usize {
        self.t.rows()
    }

    fn col_acc(&self, name: &str) -> Option<Acc<'a>> {
        if name == ROW {
            return Some(Acc::row());
        }
        self.t.col(name).map(|c| Acc::column(self.t, c))
    }

    pub fn acc(&self, name: &str) -> Option<Acc<'a>> {
        if name == "group" {
            return self.col_acc(self.k.group.as_deref()?);
        }
        // The mirror keeps joined fields as columns of their own.
        if let Some(c) = self.t.col(name) {
            return Some(Acc::column(self.t, c));
        }
        match self.cfg.field(self.k, name) {
            Field::Col(c, _) => self.col_acc(&c),
            Field::Derived(a, b) => {
                let (a, b) = (self.col_acc(&a)?, self.col_acc(&b)?);
                let f: std::sync::Arc<dyn Fn(usize) -> Option<f64> + Send + Sync + 'a> =
                    std::sync::Arc::new(move |r: usize| match ((a.num)(r), (b.num)(r)) {
                        (Some(x), Some(y)) if y != 0.0 => Some(x / y),
                        _ => None,
                    });
                let f2 = f.clone();
                Some(Acc {
                    num: Box::new(move |r| f(r)),
                    key: Box::new(move |r| f2(r).map(|x| (x + 0.0).to_bits())),
                    dict: None,
                    ty: Ty::Float,
                })
            }
            Field::Joined(i, c, _) => {
                let j = &self.cfg.joins[i];
                let dim = self.st.tables.get(&j.table)?;
                let (dk, dc) = (Acc::column(dim, dim.col(&j.key)?), Acc::column(dim, dim.col(&c)?));
                // Dimension key (as text) -> dimension row.
                let mut by_key: HashMap<String, usize> = HashMap::new();
                for r in 0..dim.rows() {
                    if let Some(k) = (dk.key)(r) {
                        by_key.entry(dk.name(k)).or_insert(r);
                    }
                }
                let on = self.col_acc(&j.on)?;
                let to_dim: Box<dyn Fn(usize) -> Option<usize> + Send + Sync> = match on.dict {
                    Some(d) => {
                        let map: Vec<Option<usize>> = d.iter().map(|s| by_key.get(s).copied()).collect();
                        let key = on.key;
                        Box::new(move |r| key(r).and_then(|c| map[c as usize]))
                    }
                    None => {
                        let map: HashMap<u64, usize> = by_key
                            .iter()
                            .filter_map(|(s, r)| s.trim().parse::<f64>().ok().map(|x| ((x + 0.0).to_bits(), *r)))
                            .collect();
                        let key = on.key;
                        Box::new(move |r| key(r).and_then(|c| map.get(&c).copied()))
                    }
                };
                let to_dim = std::sync::Arc::new(to_dim);
                let t2 = to_dim.clone();
                let Acc { num, key, dict, ty } = dc;
                Some(Acc {
                    num: Box::new(move |r| to_dim(r).and_then(&num)),
                    key: Box::new(move |r| t2(r).and_then(&key)),
                    dict,
                    ty,
                })
            }
            Field::Missing => None,
        }
    }

    fn date_acc(&self) -> Option<Acc<'a>> {
        self.col_acc(self.k.date.as_deref()?)
    }

    /// The request's conditions as one row test (numeric ones on `skip` left out).
    pub fn filter(&self, r: &Req, skip: Option<&str>) -> Result<Box<dyn Fn(usize) -> bool + Send + Sync + 'a>, String> {
        let mut tests: Vec<Box<dyn Fn(usize) -> bool + Send + Sync + 'a>> = Vec::new();
        let mut never = false;
        for (f, vals) in &r.wh {
            match self.acc(f) {
                Some(a) => {
                    let allowed = a.keys_of(vals);
                    let key = a.key;
                    tests.push(Box::new(move |row| key(row).is_some_and(|k| allowed.contains(&k))));
                }
                None => never = true,
            }
        }
        for (f, op, x) in &r.nums {
            if Some(f.as_str()) == skip {
                continue;
            }
            let a = self.acc(f).ok_or(format!("{} has no field {f}", self.k.name))?;
            let (op, x, num) = (op.clone(), *x, a.num);
            tests.push(Box::new(move |row| num(row).is_some_and(|y| op_holds(y, &op, x))));
        }
        if let Some(g) = &r.group {
            let a = self.acc("group").ok_or("no group column")?;
            let allowed = a.keys_of(std::slice::from_ref(g));
            let key = a.key;
            tests.push(Box::new(move |row| key(row).is_some_and(|k| allowed.contains(&k))));
        }
        if let Some((lo, hi)) = r.groups_between {
            let num = self.acc("group").ok_or("no group column")?.num;
            tests.push(Box::new(move |row| num(row).is_some_and(|y| y >= lo && y <= hi)));
        }
        if r.since.is_some() || r.until.is_some() {
            let a = self.date_acc().ok_or("no date column")?;
            let lo = r.since.as_deref().map(pad_day);
            let hi = match &r.until {
                Some(u) => Some(after_prefix(u).ok_or(format!("cannot read until {u}"))?),
                None => None,
            };
            match a.dict {
                Some(d) => {
                    let ok: Vec<bool> = d
                        .iter()
                        .map(|s| {
                            lo.as_deref().is_none_or(|l| s.as_str() >= l)
                                && hi.as_deref().is_none_or(|h| s.as_str() < h)
                        })
                        .collect();
                    let key = a.key;
                    tests.push(Box::new(move |row| key(row).is_some_and(|k| ok[k as usize])));
                }
                None => {
                    let lo = lo.and_then(|l| parse_time(&l)).unwrap_or(f64::NEG_INFINITY);
                    let hi = hi.and_then(|h| parse_time(&h)).unwrap_or(f64::INFINITY);
                    let num = a.num;
                    tests.push(Box::new(move |row| num(row).is_some_and(|y| y >= lo && y < hi)));
                }
            }
        }
        if let Some((a, b)) = r.id_range {
            let id = self.k.id.as_deref().ok_or(format!("{} has no numeric id", self.k.name))?;
            let num = self.col_acc(id).ok_or("no id column")?.num;
            let (a, b) = (a as f64, b as f64);
            tests.push(Box::new(move |row| num(row).is_some_and(|y| y >= a && y <= b)));
        }
        if never {
            return Ok(Box::new(|_| false));
        }
        Ok(Box::new(move |row| tests.iter().all(|t| t(row))))
    }
}

/// Totals over matching rows.
#[derive(Debug, Clone)]
struct Agg {
    n: u64,
    has: u64,
    sum: f64,
    min: f64,
    max: f64,
    sum2: f64,
    keys: HashSet<u64>,
    vals: Vec<f64>,
}

impl Default for Agg {
    fn default() -> Agg {
        Agg {
            n: 0,
            has: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            sum2: 0.0,
            keys: HashSet::new(),
            vals: Vec::new(),
        }
    }
}

impl Agg {
    fn merge(&mut self, o: Agg) {
        self.n += o.n;
        self.has += o.has;
        self.sum += o.sum;
        self.sum2 += o.sum2;
        self.min = self.min.min(o.min);
        self.max = self.max.max(o.max);
        self.keys.extend(o.keys);
        self.vals.extend(o.vals);
    }
}

/// Run `f` over row ranges on every core and collect the partials.
pub fn par<T: Send>(rows: usize, f: impl Fn(usize, usize) -> T + Sync) -> Vec<T> {
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()).min(rows.div_ceil(65_536)).max(1);
    let chunk = rows.div_ceil(threads).max(1);
    let f = &f;
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|t| (t * chunk, ((t + 1) * chunk).min(rows)))
            .map(|(a, b)| s.spawn(move || f(a, b.max(a))))
            .collect();
        handles.into_iter().map(|h| h.join().expect("a scan thread panicked")).collect()
    })
}

fn value_of(r: &Req, a: &Agg) -> Value {
    match r.metric.as_str() {
        "count" => json!(a.n),
        "distinct" => json!(a.keys.len()),
        "sum" if a.has > 0 => json!(a.sum),
        "avg" if a.has > 0 => json!(a.sum / a.has as f64),
        "min" if a.has > 0 => json!(a.min),
        "max" if a.has > 0 => json!(a.max),
        "ratio" if a.sum2 != 0.0 => json!(a.sum / a.sum2),
        _ => Value::Null,
    }
}

/// Run `f` over every row, or over `rows` only, on every core.
fn par_rows<T: Send>(
    n: usize,
    rows: Option<&[u32]>,
    f: impl Fn(&mut dyn Iterator<Item = usize>) -> T + Sync,
) -> Vec<T> {
    match rows {
        None => par(n, |lo, hi| f(&mut (lo..hi))),
        Some(rs) => par(rs.len(), |lo, hi| f(&mut rs[lo..hi].iter().map(|r| *r as usize))),
    }
}

/// The exact answer, from the store.
pub fn answer(cfg: &Config, st: &Stores, r: &Req) -> Result<Value, String> {
    answer_in(cfg, st, r, None)
}

/// Every field `r` reads, as the view sees it (None: one is missing).
pub fn covers(v: &View, r: &Req) -> bool {
    let mut names: Vec<&str> = r.wh.iter().map(|(f, _)| f.as_str()).collect();
    names.extend(r.nums.iter().map(|(f, _, _)| f.as_str()));
    names.extend(r.field.as_deref());
    if r.metric == "ratio" {
        names.extend(r.field2.as_deref());
    }
    names.extend(r.by.as_deref());
    if r.group.is_some() || r.groups_between.is_some() {
        names.push("group");
    }
    if (r.since.is_some() || r.until.is_some()) && v.date_acc().is_none() {
        return false;
    }
    if r.id_range.is_some() && v.k.id.as_deref().and_then(|i| v.col_acc(i)).is_none() {
        return false;
    }
    names.iter().all(|n| v.acc(n).is_some())
}

/// The exact answer over `rows` (all rows when None), which must include
/// every row that matches.
pub fn answer_in(cfg: &Config, st: &Stores, r: &Req, rows: Option<&[u32]>) -> Result<Value, String> {
    let v = View::new(cfg, st, &r.kind)?;
    if let Some(id) = &r.lookup {
        return lookup(&v, id);
    }
    let keep = v.filter(r, None)?;
    let need = |f: &Option<String>| -> Result<Option<Acc>, String> {
        match f {
            Some(name) => Ok(Some(v.acc(name).ok_or(format!("{} has no field {name}", v.k.name))?)),
            None => Ok(None),
        }
    };
    let metric = r.metric.as_str();
    let fa = if metric == "count" { None } else { need(&r.field)? };
    let fb = if metric == "ratio" { need(&r.field2)? } else { None };
    let by = match &r.by {
        Some(b) => Some(v.acc(b).ok_or(format!("{} has no field {b}", v.k.name))?),
        None => None,
    };
    let add = |a: &mut Agg, row: usize| {
        a.n += 1;
        if let Some(f) = &fa {
            match metric {
                "distinct" => {
                    if let Some(k) = (f.key)(row) {
                        a.keys.insert(k);
                    }
                }
                "quantile" => {
                    if let Some(x) = (f.num)(row) {
                        a.vals.push(x);
                    }
                }
                "ratio" => {
                    if let Some(x) = (f.num)(row) {
                        a.sum += x;
                    }
                    if let Some(y) = fb.as_ref().and_then(|b| (b.num)(row)) {
                        a.sum2 += y;
                    }
                }
                _ => {
                    if let Some(x) = (f.num)(row) {
                        a.has += 1;
                        a.sum += x;
                        a.min = a.min.min(x);
                        a.max = a.max.max(x);
                    }
                }
            }
        }
    };
    if let Some(by) = &by {
        if metric == "quantile" {
            return Err("a quantile per key is not supported; ask per key".into());
        }
        let parts = par_rows(v.rows(), rows, |it| {
            let mut m: HashMap<u64, Agg> = HashMap::new();
            for row in it {
                if keep(row)
                    && let Some(k) = (by.key)(row)
                {
                    add(m.entry(k).or_default(), row);
                }
            }
            m
        });
        let mut all: HashMap<u64, Agg> = HashMap::new();
        for p in parts {
            for (k, a) in p {
                match all.get_mut(&k) {
                    Some(x) => x.merge(a),
                    None => {
                        all.insert(k, a);
                    }
                }
            }
        }
        let mut rows: Vec<(String, Agg)> = all.into_iter().map(|(k, a)| (by.name(k), a)).collect();
        rows.sort_by(|a, b| b.1.n.cmp(&a.1.n).then_with(|| a.0.cmp(&b.0)));
        rows.truncate(r.limit);
        let out: Vec<Value> =
            rows.iter().map(|(k, a)| json!({"key": k, "count": a.n, "value": value_of(r, a)})).collect();
        return Ok(json!({"covered": true, "rows": out}));
    }
    let mut total = Agg::default();
    for p in par_rows(v.rows(), rows, |it| {
        let mut a = Agg::default();
        for row in it {
            if keep(row) {
                add(&mut a, row);
            }
        }
        a
    }) {
        total.merge(p);
    }
    if metric == "quantile" {
        let n = total.vals.len();
        if n == 0 {
            return Ok(json!({"covered": true, "value": null, "count": 0}));
        }
        let rank = ((r.q * n as f64).ceil() as usize).max(1);
        let (_, x, _) = total.vals.select_nth_unstable_by(rank - 1, |a, b| a.total_cmp(b));
        return Ok(json!({"covered": true, "value": *x, "count": n}));
    }
    Ok(json!({"covered": true, "value": value_of(r, &total), "count": total.n}))
}

fn lookup(v: &View, id: &Value) -> Result<Value, String> {
    let idc = v.k.id.as_deref().ok_or(format!("{} has no id column", v.k.name))?;
    let want = match id {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
    .ok_or("ids are numbers")?;
    let row = if idc == ROW {
        Some(want as usize - 1).filter(|r| *r < v.rows() && want >= 1.0)
    } else {
        let a = v.col_acc(idc).ok_or("no id column")?;
        par(v.rows(), |lo, hi| (lo..hi).find(|r| (a.num)(*r) == Some(want))).into_iter().flatten().next()
    };
    let Some(row) = row else { return Ok(json!({"covered": true, "found": false})) };
    let rec: serde_json::Map<String, Value> =
        v.t.meta
            .columns
            .iter()
            .enumerate()
            .map(|(c, m)| (m.name.clone(), v.t.text(c, row).map_or(Value::Null, Value::String)))
            .collect();
    Ok(json!({"covered": true, "found": true, "record": rec}))
}

/// Totals of every cube measure over the request's conditions and range
/// edges on `field`, in the cube's cell shape.
pub fn cell(
    cfg: &Config,
    st: &Stores,
    r: &Req,
    measures: &[String],
    field: &str,
    edges: &[(crate::v3::sqlgen::Bound, crate::v3::sqlgen::Bound)],
) -> Result<Value, String> {
    let v = View::new(cfg, st, &r.kind)?;
    let keep = v.filter(r, Some(field))?;
    let f = v.acc(field).ok_or(format!("{} has no field {field}", v.k.name))?;
    let ms: Vec<Option<Acc>> = measures.iter().map(|m| v.acc(m)).collect();
    let in_edge = |x: f64| {
        edges.iter().any(|(lo, hi)| {
            lo.is_none_or(|(l, inc)| if inc { x >= l } else { x > l })
                && hi.is_none_or(|(h, inc)| if inc { x <= h } else { x < h })
        })
    };
    let m = measures.len();
    let parts = par(v.rows(), |lo, hi| {
        let (mut n, mut sum, mut min, mut max, mut has) =
            (0u64, vec![0.0; m], vec![f64::INFINITY; m], vec![f64::NEG_INFINITY; m], vec![0u64; m]);
        for row in lo..hi {
            if !keep(row) || !(f.num)(row).is_some_and(in_edge) {
                continue;
            }
            n += 1;
            for (i, a) in ms.iter().enumerate() {
                if let Some(x) = a.as_ref().and_then(|a| (a.num)(row)) {
                    has[i] += 1;
                    sum[i] += x;
                    min[i] = min[i].min(x);
                    max[i] = max[i].max(x);
                }
            }
        }
        (n, sum, min, max, has)
    });
    let (mut n, mut sum, mut min, mut max, mut has) =
        (0u64, vec![0.0; m], vec![f64::INFINITY; m], vec![f64::NEG_INFINITY; m], vec![0u64; m]);
    for (pn, ps, pmin, pmax, ph) in parts {
        n += pn;
        for i in 0..m {
            sum[i] += ps[i];
            min[i] = min[i].min(pmin[i]);
            max[i] = max[i].max(pmax[i]);
            has[i] += ph[i];
        }
    }
    let finite = |v: &[f64]| v.iter().map(|x| if x.is_finite() { json!(x) } else { Value::Null }).collect::<Vec<_>>();
    Ok(json!({"n": n, "sum": sum, "min": finite(&min), "max": finite(&max), "has": has}))
}
