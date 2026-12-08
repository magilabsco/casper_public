//! The cube from the source's rows: streamed out of the database (each
//! thread its own connection and id range) or read from the column store,
//! and added up in Casper. Updates add the rows above each kind's id watermark.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use serde::Serialize;

use super::dialect::{Select, Ty};
use super::source::{self, Val};
use super::sqlgen::Ctx;
use super::store::day_of;
use super::store::scan::{Acc, Stores, View, par};
use super::{Config, KindMap, bitmap, changes, err, mirror};
use crate::cube::{Cube, Schema};
use crate::cube2::{self, BITS, Dims, Grains, LOW, Lookups};

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub mode: String,
    pub rows: u64,
    pub cells: usize,
    pub bytes: u64,
    pub ms: u64,
    pub notes: Vec<String>,
}

/// Distinct text values of a field over a kind (rows above `above` only), at most `limit` + 1.
fn distinct(
    cfg: &Config,
    st: Option<&Stores>,
    k: &KindMap,
    field: &str,
    above: Option<u64>,
    limit: usize,
) -> Result<Vec<String>, String> {
    match st {
        Some(st) => {
            let v = View::new(cfg, st, &k.name)?;
            let Some(a) = v.acc(field) else { return Ok(Vec::new()) };
            let id = k.id.as_deref().and_then(|i| v.acc(i));
            let from = above.unwrap_or(0) as f64;
            let parts = par(v.rows(), |lo, hi| {
                let mut s = std::collections::HashSet::new();
                for r in lo..hi {
                    if let (Some(idf), true) = (&id, above.is_some())
                        && (idf.num)(r).is_none_or(|x| x <= from)
                    {
                        continue;
                    }
                    if let Some(key) = (a.key)(r) {
                        s.insert(key);
                        if s.len() > limit {
                            break;
                        }
                    }
                }
                s
            });
            let mut all = std::collections::HashSet::new();
            for p in parts {
                all.extend(p);
            }
            let mut out: Vec<String> = all.into_iter().map(|key| a.name(key)).collect();
            out.sort();
            out.dedup();
            Ok(out)
        }
        None => {
            let db = cfg.source.db.as_ref().ok_or("no source")?;
            let mut conn = source::connect(db)?;
            let mut c = Ctx::new(cfg, k, conn.dialect());
            let Some((e, _)) = c.expr(field) else { return Ok(Vec::new()) };
            let mut wh = vec![format!("{e} IS NOT NULL")];
            if let (Some(a), Some(id)) = (above, &k.id) {
                wh.push(format!("{} > {a}", c.col(id)));
            }
            let sel = Select {
                cols: vec![format!("{} AS v", c.d.text(&e))],
                from: c.from(),
                wh,
                group: vec![c.d.text(&e)],
                limit: Some(limit as u64 + 1),
                ..Default::default()
            };
            let mut out: Vec<String> = conn.query(&sel.render(c.d))?.iter().filter_map(|r| r[0].text()).collect();
            out.sort();
            out.dedup();
            Ok(out)
        }
    }
}

/// Value-listing queries a build runs at once (each its own connection).
const DISTINCT_QUERIES: usize = 8;

/// `f` over every job, on up to `workers` threads; results in the jobs' order.
pub(crate) fn run_jobs<J: Sync, T: Send>(
    jobs: &[J],
    workers: usize,
    f: impl Fn(&J) -> Result<T, String> + Sync,
) -> Result<Vec<T>, String> {
    let workers = workers.clamp(1, jobs.len().max(1));
    if workers == 1 {
        return jobs.iter().map(&f).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let mut out: Vec<(usize, Result<T, String>)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                s.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(j) = jobs.get(i) else { break };
                        mine.push((i, f(j)));
                    }
                    mine
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap_or_default()).collect()
    });
    if out.len() != jobs.len() {
        return Err("a value-listing thread panicked".into());
    }
    out.sort_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, r)| r).collect()
}

fn merge_values(old: &[String], new: Vec<String>) -> Vec<String> {
    let mut out = old.to_vec();
    let seen: std::collections::HashSet<String> = old.iter().cloned().collect();
    for v in new {
        if !seen.contains(&v) {
            out.push(v);
        }
    }
    out
}

/// What the cube is built over. With `keep` (updating), existing values keep
/// their positions and only rows above the watermark are read.
pub fn dims(cfg: &Config, st: Option<&Stores>, keep: Option<&Schema>, notes: &mut Vec<String>) -> Result<Dims, String> {
    let above = |k: &KindMap| keep.map(|s| s.watermark.get(&k.name).copied().unwrap_or(0));
    // Every field's values over every kind, the database's queries run side by side.
    let filters = cfg.all_filters();
    let mut jobs: Vec<(&str, &KindMap, usize)> = Vec::new();
    for f in &filters {
        let limit = if Some(f) == cfg.bits.as_ref() { BITS } else { LOW.max(64) };
        jobs.extend(cfg.kinds.iter().map(|k| (f.as_str(), k, limit)));
    }
    let groups_from = jobs.len();
    jobs.extend(cfg.kinds.iter().map(|k| ("group", k, 5_000_000)));
    let found = run_jobs(&jobs, if st.is_some() { 1 } else { DISTINCT_QUERIES }, |(f, k, limit)| {
        distinct(cfg, st, k, f, above(k), *limit)
    })?;
    let mut by_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for f in filters.iter().cloned() {
        let mut vals: Vec<String> = Vec::new();
        for ((jf, _, _), v) in jobs[..groups_from].iter().zip(&found) {
            if *jf == f {
                vals.extend(v.iter().cloned());
            }
        }
        vals.sort();
        vals.dedup();
        let old = keep.and_then(|s| {
            s.facets
                .iter()
                .find(|(n, _)| *n == f)
                .map(|(_, v)| v.clone())
                .or_else(|| s.bits_field.as_ref().filter(|(n, _)| *n == f).map(|(_, v)| v.clone()))
        });
        // A field the cube left out stays out (new rows alone do not show all its values).
        if keep.is_some() && old.is_none() {
            continue;
        }
        by_field.insert(f, merge_values(old.as_deref().unwrap_or(&[]), vals));
    }
    let mut facets = Vec::new();
    let mut bits_field = None;
    for (f, vals) in by_field {
        if Some(&f) == cfg.bits.as_ref() {
            if vals.len() <= BITS {
                bits_field = Some((f, vals));
            } else {
                notes.push(format!("{f} has more than {BITS} values: no distinct counts"));
            }
        } else if vals.len() <= LOW {
            facets.push((f, vals));
        } else {
            notes.push(format!("{f} has {} or more values (more than {LOW}): left to the source", vals.len()));
        }
    }
    let mut groups = Vec::new();
    for v in &found[groups_from..] {
        groups.extend(v.iter().cloned());
    }
    groups.sort();
    groups.dedup();
    let groups = merge_values(keep.map(|s| s.groups.as_slice()).unwrap_or(&[]), groups);
    let kinds = merge_values(
        keep.map(|s| s.kinds.as_slice()).unwrap_or(&[]),
        cfg.kinds.iter().map(|k| k.name.clone()).collect(),
    );
    let ids: Vec<&str> = cfg.kinds.iter().filter_map(|k| k.id.as_deref()).collect();
    Ok(Dims {
        kinds,
        groups,
        facets,
        bits_field,
        base: cfg.measures.clone(),
        derived: Dims::derive(&cfg.measures, &cfg.derived),
        id_field: ids.first().filter(|i| ids.iter().all(|x| x == *i)).map(|s| s.to_string()),
        group_field: cfg.kinds.iter().find_map(|k| k.group.clone()),
        ranges: cfg.ranges.iter().filter(|r| cfg.measures.contains(&r.field)).cloned().collect(),
        extra: cfg.extra.clone(),
    })
}

/// A row's facets, bits value and measures, as indices and numbers.
struct RowBuf {
    fvals: Vec<Option<String>>,
    digits: Vec<usize>,
    vals: Vec<Option<f64>>,
}

impl RowBuf {
    fn new(d: &Dims) -> RowBuf {
        RowBuf { fvals: vec![None; d.facets.len()], digits: vec![0; d.facets.len()], vals: vec![None; d.m()] }
    }

    fn derive(&mut self, d: &Dims) {
        let nb = d.base.len();
        for (j, (a, b, _)) in d.derived.iter().enumerate() {
            self.vals[nb + j] = match (self.vals[*a], self.vals[*b]) {
                (Some(x), Some(y)) if y != 0.0 => Some(x / y),
                _ => None,
            };
        }
    }
}

/// The cube build's row: group, day, the facets, the bits field, the measures, the id.
fn row_cols(c: &mut Ctx, d: &Dims, k: &KindMap, dty: Ty) -> Vec<String> {
    let mut cols = vec![
        k.group.as_deref().map_or("NULL".into(), |g| c.d.text(&c.col(g))),
        k.date.as_deref().map_or("NULL".into(), |dt| c.d.day(&c.col(dt), dty)),
    ];
    for (f, _) in &d.facets {
        cols.push(c.expr(f).map_or("NULL".into(), |(e, _)| c.d.text(&e)));
    }
    cols.push(d.bits_field.as_ref().and_then(|(f, _)| c.expr(f)).map_or("NULL".into(), |(e, _)| c.d.text(&e)));
    for m in &d.base {
        cols.push(c.expr(m).map_or("NULL".into(), |(e, _)| c.d.real(&e)));
    }
    cols.push(k.id.as_deref().map_or("NULL".into(), |i| c.d.int(&c.col(i))));
    cols
}

/// Add one row (in `row_cols` layout) to `gr`. False when one of its values
/// is not in the dimensions (the row is still added, with that value missing).
fn add_row(gr: &mut Grains, lk: &Lookups, d: &Dims, rb: &mut RowBuf, ki: u8, row: &[Val]) -> bool {
    let (nf, nb) = (d.facets.len(), d.base.len());
    let gtext = row[0].text();
    let group = gtext.as_deref().and_then(|g| lk.groups.get(g).copied()).unwrap_or(0);
    let mut known = gtext.is_none() || group > 0;
    let day = row[1].text().unwrap_or_default();
    for f in 0..nf {
        rb.fvals[f] = row[2 + f].text();
    }
    let combo = lk.combo(&rb.fvals, &mut rb.digits);
    known &= (0..nf).all(|f| rb.fvals[f].is_none() || rb.digits[f] > 0);
    let btext = row[2 + nf].text();
    let bit = btext.as_deref().and_then(|b| lk.bits.get(b).copied());
    known &= btext.is_none() || d.bits_field.is_none() || bit.is_some();
    for j in 0..nb {
        rb.vals[j] = row[3 + nf + j].f64();
    }
    rb.derive(d);
    let id = row[3 + nf + nb].i64().map(|x| x as u64);
    gr.add(ki, group, &day, combo, &rb.digits, &lk.singles, &rb.vals, bit, id);
    known
}

/// Rows of one kind from the database, `threads` connections over id ranges.
/// With `mirror`, the rows are also written (in id order) to parts for the mirror.
fn feed_db(
    cfg: &Config,
    d: &Dims,
    k: &KindMap,
    ki: u8,
    above: Option<u64>,
    threads: usize,
    mirror: Option<(&[mirror::Col], &std::path::Path, Option<f64>)>,
) -> Result<(Grains, Vec<mirror::Part>), String> {
    let db = cfg.source.db.as_ref().ok_or("no database")?;
    let mut conn = source::connect(db)?;
    let mut c = Ctx::new(cfg, k, conn.dialect());
    let dty = cfg.date_ty(k);
    let cols = row_cols(&mut c, d, k, dty);
    let from = c.from();
    let dialect = c.d;
    let idcol = k.id.as_deref().map(|i| c.col(i));
    let mut base_wh = Vec::new();
    if let (Some(a), Some(id)) = (above, &idcol) {
        base_wh.push(format!("{id} > {a}"));
    }
    // Id ranges for the threads.
    let mut ranges: Vec<Vec<String>> = vec![base_wh.clone()];
    if let (Some(id), true) = (&idcol, threads > 1) {
        let sel = Select {
            cols: vec![dialect.int(&format!("MIN({id})")), dialect.int(&format!("MAX({id})"))],
            from: from.clone(),
            wh: base_wh.clone(),
            ..Default::default()
        };
        let row = conn.query(&sel.render(dialect))?.into_iter().next().unwrap_or_default();
        if let (Some(lo), Some(hi)) = (row.first().and_then(Val::i64), row.get(1).and_then(Val::i64)) {
            let span = (hi - lo + 1).max(1);
            let step = ((span + threads as i64 - 1) / threads as i64).max(1);
            ranges = (0..threads as i64)
                .map(|t| {
                    let mut wh = base_wh.clone();
                    wh.push(format!("{id} >= {}", lo + t * step));
                    wh.push(format!("{id} < {}", lo + (t + 1) * step));
                    wh
                })
                .collect();
        }
    }
    drop(conn);
    let lk = Lookups::new(d);
    // The mirror is in id order: each thread's range in order, ranges ascending.
    let order = if mirror.is_some() && idcol.is_some() { vec![cols.len().to_string()] } else { Vec::new() };
    let partials: Vec<Result<(Grains, Option<mirror::Part>), String>> = std::thread::scope(|s| {
        let handles: Vec<_> = ranges
            .iter()
            .enumerate()
            .map(|(t, wh)| {
                let sql = Select {
                    cols: cols.clone(),
                    from: from.clone(),
                    wh: wh.clone(),
                    order: order.clone(),
                    ..Default::default()
                }
                .render(dialect);
                let lk = &lk;
                s.spawn(move || -> Result<(Grains, Option<mirror::Part>), String> {
                    let mut conn = source::connect(db)?;
                    let mut gr = Grains::new(d);
                    let mut rb = RowBuf::new(d);
                    let mut part = match mirror {
                        Some((mc, dir, _)) => Some(mirror::Part::new(dir.join(format!("part{t}")), mc)?),
                        None => None,
                    };
                    // The mirror's id column is its first.
                    let (id_slot, mirror_above) = mirror.map_or((0, None), |(mc, _, a)| (mc[0].slot, a));
                    conn.stream(&sql, &mut |row| {
                        add_row(&mut gr, lk, d, &mut rb, ki, row);
                        if let Some(p) = &mut part
                            && mirror_above.is_none_or(|w| row[id_slot].f64().is_some_and(|x| x > w))
                        {
                            p.push(row)?;
                        }
                        Ok(())
                    })?;
                    Ok((gr, part))
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err("a reader thread panicked".into()))).collect()
    });
    let mut all = Grains::new(d);
    let mut parts = Vec::new();
    for p in partials {
        let (gr, part) = p?;
        all.absorb(gr);
        parts.extend(part);
    }
    Ok((all, parts))
}

/// Changed rows of one kind from the change log (entries `after`..=`upto`,
/// rows at or below the watermark `w`): the totals of the old versions and
/// of the new ones, the rows for the mirror, and whether every value was in
/// the dimensions.
fn feed_changes(
    cfg: &Config,
    d: &Dims,
    k: &KindMap,
    ki: u8,
    after: u64,
    upto: u64,
    w: u64,
) -> Result<(Grains, Grains, Vec<mirror::Change>, bool), String> {
    let db = cfg.source.db.as_ref().ok_or("no database")?;
    let mut conn = source::connect(db)?;
    let mut c = Ctx::new(cfg, k, conn.dialect());
    c.base = Some(changes::rows_subquery(k, after, upto));
    let dty = cfg.date_ty(k);
    let mut cols = row_cols(&mut c, d, k, dty);
    let n = cols.len();
    cols.push("casper_t.casper_op".into());
    cols.push(c.d.int("casper_t.casper_seq"));
    let id = k.id.as_deref().ok_or("change tracking needs an id")?;
    let sel = Select {
        cols,
        from: c.from(),
        wh: vec![format!("{} <= {w}", c.col(id))],
        order: vec![(n + 2).to_string()],
        ..Default::default()
    };
    let lk = Lookups::new(d);
    let (mut plus, mut minus) = (Grains::new(d), Grains::new(d));
    let mut rb = RowBuf::new(d);
    let mut out = Vec::new();
    let mut known = true;
    conn.stream(&sel.render(c.d), &mut |row| {
        let op = row[n].text().and_then(|s| s.chars().next()).unwrap_or('?');
        let gr = if op == '+' { &mut plus } else { &mut minus };
        known &= add_row(gr, &lk, d, &mut rb, ki, &row[..n]);
        out.push(mirror::Change { op, row: row[..n].to_vec() });
        Ok(())
    })?;
    Ok((plus, minus, out, known))
}

/// Keys of a field -> index + 1 (0: not a known value).
struct KeyMap {
    dense: Option<Vec<usize>>,
    sparse: HashMap<u64, usize>,
}

impl KeyMap {
    fn new(a: &Acc, values: &[String]) -> KeyMap {
        let pos: HashMap<&str, usize> = values.iter().enumerate().map(|(i, v)| (v.as_str(), i + 1)).collect();
        match a.dict {
            Some(dict) => KeyMap {
                dense: Some(dict.iter().map(|s| pos.get(s.as_str()).copied().unwrap_or(0)).collect()),
                sparse: HashMap::new(),
            },
            None => KeyMap {
                dense: None,
                sparse: values
                    .iter()
                    .enumerate()
                    .filter_map(|(i, v)| v.trim().parse::<f64>().ok().map(|x| ((x + 0.0).to_bits(), i + 1)))
                    .collect(),
            },
        }
    }

    #[inline]
    fn get(&self, key: Option<u64>) -> usize {
        match (key, &self.dense) {
            (None, _) => 0,
            (Some(k), Some(d)) => d[k as usize],
            (Some(k), None) => self.sparse.get(&k).copied().unwrap_or(0),
        }
    }
}

/// Rows of one kind from the column store, on every core.
fn feed_store(cfg: &Config, st: &Stores, d: &Dims, k: &KindMap, ki: u8, above: Option<u64>) -> Result<Grains, String> {
    let v = View::new(cfg, st, &k.name)?;
    let group = v.acc("group");
    let gmap = group.as_ref().map(|g| KeyMap::new(g, &d.groups));
    let date = k.date.as_deref().and_then(|dt| v.acc(dt));
    let facets: Vec<(Option<Acc>, Option<KeyMap>)> = d
        .facets
        .iter()
        .map(|(f, vals)| {
            let a = v.acc(f);
            let m = a.as_ref().map(|a| KeyMap::new(a, vals));
            (a, m)
        })
        .collect();
    let bits = d.bits_field.as_ref().and_then(|(f, vals)| {
        let a = v.acc(f)?;
        let m = KeyMap::new(&a, vals);
        Some((a, m))
    });
    let measures: Vec<Option<Acc>> = d.base.iter().map(|m| v.acc(m)).collect();
    let id = k.id.as_deref().and_then(|i| v.acc(i));
    let text_days: Option<Vec<String>> =
        date.as_ref().and_then(|a| a.dict.map(|dd| dd.iter().map(|s| s.chars().take(10).collect()).collect()));
    let singles = Lookups::new(d).singles;
    let radix: Vec<usize> = d.facets.iter().map(|(_, v)| v.len() + 1).collect();
    let from = above.map(|a| a as f64);
    let parts = par(v.rows(), |lo, hi| {
        let mut gr = Grains::new(d);
        let mut rb = RowBuf::new(d);
        let mut day_cache: HashMap<i64, String> = HashMap::new();
        let empty = String::new();
        for r in lo..hi {
            let idv = id.as_ref().and_then(|a| (a.num)(r));
            if let Some(f) = from
                && idv.is_none_or(|x| x <= f)
            {
                continue;
            }
            let g = match (&group, &gmap) {
                (Some(a), Some(m)) => m.get((a.key)(r)),
                _ => 0,
            };
            let day: &str = match (&date, &text_days) {
                (Some(a), Some(td)) => (a.key)(r).map_or(&empty, |c| &td[c as usize]),
                (Some(a), None) => match (a.num)(r) {
                    Some(secs) => {
                        let dn = (secs / 86_400.0).floor() as i64;
                        day_cache.entry(dn).or_insert_with(|| day_of(secs))
                    }
                    None => &empty,
                },
                _ => &empty,
            };
            let (mut combo, mut mult) = (0, 1);
            for (f, (a, m)) in facets.iter().enumerate() {
                let digit = match (a, m) {
                    (Some(a), Some(m)) => m.get((a.key)(r)),
                    _ => 0,
                };
                rb.digits[f] = digit;
                combo += digit * mult;
                mult *= radix[f];
            }
            let bit = bits.as_ref().map(|(a, m)| m.get((a.key)(r))).filter(|b| *b > 0).map(|b| b - 1);
            for (j, a) in measures.iter().enumerate() {
                rb.vals[j] = a.as_ref().and_then(|a| (a.num)(r));
            }
            rb.derive(d);
            gr.add(ki, g, day, combo, &rb.digits, &singles, &rb.vals, bit, idv.map(|x| x as u64));
        }
        gr
    });
    let mut all = Grains::new(d);
    for p in parts {
        all.absorb(p);
    }
    Ok(all)
}

/// Totals of every kind's rows (above the watermarks with `keep`). Database
/// rows also go to the mirror (a new one, or appended with `keep`).
/// With `reuse` (a full build whose mirror already holds the rows up to the
/// old cube's watermarks), only rows above those go to the mirror.
fn grains(
    cfg: &Config,
    st: Option<&Stores>,
    d: &Dims,
    keep: Option<&Schema>,
    threads: usize,
    reuse: Option<&Schema>,
) -> Result<Grains, String> {
    let mut all = Grains::new(d);
    for k in &cfg.kinds {
        let ki = d.kinds.iter().position(|x| *x == k.name).ok_or("kind missing from dimensions")? as u8;
        let above = keep.map(|s| s.watermark.get(&k.name).copied().unwrap_or(0));
        if keep.is_some() && k.id.is_none() {
            continue;
        }
        let gr = match st {
            Some(st) => feed_store(cfg, st, d, k, ki, above)?,
            None if !cfg.bitmap => feed_db(cfg, d, k, ki, above, threads, None)?.0,
            None => {
                let cols = mirror::columns_for(cfg, d, k);
                let dir = mirror::dir(cfg, &k.table);
                let parts_dir = cfg.state_dir().join("mirror").join(".parts");
                let mirror_above = reuse.map(|s| s.watermark.get(&k.name).copied().unwrap_or(0) as f64);
                let (gr, parts) = feed_db(cfg, d, k, ki, above, threads, Some((&cols, &parts_dir, mirror_above)))?;
                mirror::finish(&dir, &k.table, &cols, parts, keep.is_some() || reuse.is_some())?;
                gr
            }
        };
        all.absorb(gr);
    }
    Ok(all)
}

/// Build the bitmap search index over the store (files) or the mirror
/// (databases); `same_rows`: the rows are the ones the old index described.
fn index(cfg: &Config, st: Option<&Stores>, same_rows: bool) -> Result<bitmap::Report, String> {
    match st {
        Some(st) => bitmap::build(cfg, st, same_rows),
        None => bitmap::build(cfg, &mirror::stores(cfg)?, same_rows),
    }
}

/// The old cube's schema when its mirror can be kept by a full build: the
/// bitmap search is on, the source is a database, every kind has an id, no
/// change-log entry came after the old cube's, and each kind's mirror has
/// exactly the columns the new cube needs. Rows above the old watermarks are
/// then appended instead of every row being rewritten.
fn reusable_mirror(cfg: &Config, d: &Dims, seq: u64) -> Option<Schema> {
    if !cfg.bitmap || cfg.is_files() || cfg.kinds.iter().any(|k| k.id.is_none()) {
        return None;
    }
    let old = Cube::load(&cfg.cube_file()).ok()?.schema;
    if old.change_seq != seq || cfg.kinds.iter().any(|k| !old.watermark.contains_key(&k.name)) {
        return None;
    }
    cfg.kinds.iter().all(|k| mirror::holds(cfg, d, k)).then_some(old)
}

/// Rows per kind now in the store or the mirror.
fn rows_now(cfg: &Config, st: Option<&Stores>) -> Result<HashMap<String, u64>, String> {
    let m;
    let st = match st {
        Some(s) => s,
        None => {
            m = mirror::stores(cfg)?;
            &m
        }
    };
    let mut out = HashMap::new();
    for k in &cfg.kinds {
        out.insert(k.name.clone(), View::new(cfg, st, &k.name)?.rows() as u64);
    }
    Ok(out)
}

/// Read new file bytes into the store (files sources).
pub fn ingest_files(
    cfg: &Config,
    threads: usize,
    whole_lines: bool,
) -> Result<Vec<super::store::ingest::Report>, String> {
    let mut out = Vec::new();
    for f in &cfg.source.files {
        for p in &f.paths {
            out.push(super::store::ingest::ingest(
                std::path::Path::new(p),
                f.format.as_deref(),
                &cfg.store_dir(&f.name),
                &f.name,
                threads,
                whole_lines,
            )?);
        }
    }
    Ok(out)
}

/// Build the whole cube and the bitmap search, and write them.
pub fn build(cfg: &Config, threads: usize) -> Result<(Cube, Report), String> {
    let started = Instant::now();
    let mut notes = Vec::new();
    // Changes logged from here on are applied by the next update.
    let seq = changes::last_seq(cfg)?.unwrap_or(0);
    let st = if cfg.is_files() { Some(Stores::open(cfg)?) } else { None };
    let d = dims(cfg, st.as_ref(), None, &mut notes)?;
    let reuse = reusable_mirror(cfg, &d, seq);
    if reuse.is_some() {
        notes.push("mirror kept: only rows above the old watermarks were added to it".into());
    }
    let gr = grains(cfg, st.as_ref(), &d, None, threads, reuse.as_ref())?;
    let rows = gr.records;
    let mut cube = cube2::finish(&d, &gr, started, Vec::new());
    cube.schema.change_seq = seq;
    std::fs::create_dir_all(cfg.state_dir()).map_err(err)?;
    let bytes = cube2::write(&cube, &cfg.cube_file())?;
    let cells = cube.cells();
    if cfg.bitmap {
        let ix = index(cfg, st.as_ref(), reuse.is_some())?;
        notes.push(format!("bitmap search: {} fields, {} bytes, {} ms", ix.fields, ix.bytes, ix.ms));
    } else {
        drop_bitmap_search(cfg)?;
        notes.push("bitmap search off: requests the cube cannot answer go to the source".into());
    }
    Ok((cube, Report { mode: "full".into(), rows, cells, bytes, ms: started.elapsed().as_millis() as u64, notes }))
}

/// Remove the index and the mirror (the bitmap search is off).
fn drop_bitmap_search(cfg: &Config) -> Result<(), String> {
    for d in [bitmap::dir(cfg), cfg.state_dir().join("mirror")] {
        if d.exists() {
            std::fs::remove_dir_all(&d).map_err(err)?;
        }
    }
    Ok(())
}

/// Whether the bitmap search is on but missing (never built, or turned on since).
fn bitmap_missing(cfg: &Config) -> bool {
    cfg.bitmap
        && (!bitmap::dir(cfg).exists()
            || (!cfg.is_files() && cfg.kinds.iter().any(|k| !mirror::dir(cfg, &k.table).join("meta.json").exists())))
}

/// A full build, with the reason in the notes.
fn rebuild(cfg: &Config, threads: usize, mut notes: Vec<String>, why: &str) -> Result<Report, String> {
    notes.push(format!("{why}: full build"));
    let (_, mut r) = build(cfg, threads)?;
    r.notes.extend(notes);
    Ok(r)
}

/// Bring the cube up to date: edits and deletes from the change log (v4),
/// then the rows above the watermarks (a full build when the cube's shape
/// would change, or a kind has no id).
pub fn update(cfg: &Config, threads: usize) -> Result<Report, String> {
    let started = Instant::now();
    let file = cfg.cube_file();
    let Ok(old) = Cube::load(&file) else { return build(cfg, threads).map(|(_, r)| r) };
    let notes = Vec::new();
    if cfg.kinds.iter().any(|k| k.id.is_none()) {
        return rebuild(cfg, threads, notes, "a kind without an id");
    }
    if bitmap_missing(cfg) {
        return rebuild(cfg, threads, notes, "the bitmap search is on but not built");
    }
    if !cfg.bitmap {
        drop_bitmap_search(cfg)?;
    }
    let mut notes = notes;
    let st = if cfg.is_files() { Some(Stores::open(cfg)?) } else { None };
    let d = dims(cfg, st.as_ref(), Some(&old.schema), &mut notes)?;
    let same = d.facets.iter().map(|(f, _)| f).eq(old.schema.facets.iter().map(|(f, _)| f))
        && d.bits_field.as_ref().map(|(f, _)| f) == old.schema.bits_field.as_ref().map(|(f, _)| f)
        && d.measures() == old.schema.measures
        && d.ranges == old.schema.ranges
        && d.extra == old.schema.extra;
    if !same {
        return rebuild(cfg, threads, notes, "the cube's shape changed");
    }
    let mut cube = old;
    let mut changed = 0u64;
    if let Some(upto) = changes::last_seq(cfg)?
        && upto > cube.schema.change_seq
    {
        let after = cube.schema.change_seq;
        if changes::truncated(cfg, after, upto)? {
            return rebuild(cfg, threads, notes, "a table was truncated");
        }
        let (mut plus, mut minus) = (Grains::new(&d), Grains::new(&d));
        let mut per_kind = Vec::new();
        for k in &cfg.kinds {
            let ki = d.kinds.iter().position(|x| *x == k.name).ok_or("kind missing from dimensions")? as u8;
            let w = cube.schema.watermark.get(&k.name).copied().unwrap_or(0);
            let (p, m, rows, known) = feed_changes(cfg, &d, k, ki, after, upto, w)?;
            if !known {
                return rebuild(cfg, threads, notes, "changed rows have values the cube has not seen");
            }
            plus.absorb(p);
            minus.absorb(m);
            per_kind.push((k, rows));
        }
        changed = plus.records + minus.records;
        cube = cube2::apply_delta(cube, &d, &plus, &minus, upto, started);
        for (k, rows) in per_kind.into_iter().filter(|_| cfg.bitmap) {
            let applied = mirror::apply(&mirror::dir(cfg, &k.table), &mirror::columns_for(cfg, &d, k), &rows)?;
            bitmap::mark(cfg, &k.name, &applied.written, &applied.removed)?;
        }
        notes.push(format!(
            "change log {after}..{upto}: {} old row versions out, {} new in",
            minus.records, plus.records
        ));
    }
    let gr = grains(cfg, st.as_ref(), &d, Some(&cube.schema), threads, None)?;
    let rows = gr.records;
    if rows == 0 && changed == 0 {
        return Ok(Report {
            mode: "unchanged".into(),
            rows: 0,
            cells: cube.cells(),
            bytes: 0,
            ms: started.elapsed().as_millis() as u64,
            notes,
        });
    }
    if rows > 0 {
        cube = cube2::merge_update(cube, &d, &gr, started);
    }
    let bytes = cube2::write(&cube, &file)?;
    // Rows the bitmaps do not describe are read on every request: past a
    // tenth of a kind's rows, rebuild them.
    if cfg.bitmap && bitmap::stale_share(cfg, &rows_now(cfg, st.as_ref())?) > 0.1 {
        let ix = index(cfg, st.as_ref(), true)?;
        notes.push(format!("bitmap search index rebuilt in {} ms", ix.ms));
    }
    Ok(Report {
        mode: if changed > 0 { "update+changes".into() } else { "update".into() },
        rows: rows + changed,
        cells: cube.cells(),
        bytes,
        ms: started.elapsed().as_millis() as u64,
        notes,
    })
}
