//! Cube v2: the same cells as the cube (C7), built and stored for speed.
//!
//! - **Build from finest-grained totals.** Four groupings hold everything:
//!   per kind × day × group, per kind × day × filter combination, per kind ×
//!   group × filter combination, and per kind × id block × filter value. Every
//!   cube cell (no condition, one filter value, two filter values) is a merge
//!   of those, so a row is touched four to seven times instead of ~26.
//! - **Let the database add up** (`duckdb` feature): the four groupings are
//!   four `GROUP BY`s in DuckDB, which reads columns and uses every core.
//! - **Native parallel build** from a Leviathan index: typed fields read with
//!   SQLite's `json_extract` (no per-record JSON objects), rowid ranges split
//!   across threads, flat arrays indexed by group and filter combination, and
//!   partial results merged (counts, sums, min, max and bitsets merge exactly).
//! - **Stored as fixed-size binary records, memory-mapped**: keys sorted for
//!   binary search, nothing parsed at load.
//! - **Incremental updates**: rows above the stored per-kind id watermark are
//!   added to existing cells; new days, groups and filter values are appended.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use memmap2::Mmap;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;

use crate::cube::{BLOCK, BlockKey, Cell, Conds, Cube, Key, RANGE_BASE, RangeSpec, Schema};

const MAGIC: &[u8; 8] = b"CASPERC2";
/// Filter fields with at most this many values are dimensions.
pub(crate) const LOW: usize = 12;
/// A field with at most this many values gets distinct-value bitsets.
pub(crate) const BITS: usize = 1_024;

/// Filter fields with their values.
type Fields = Vec<(String, Vec<String>)>;
/// The bitset field with its values.
type BitsField = Option<(String, Vec<String>)>;
/// Assembled cells and id blocks.
type Assembled = (Vec<(Key, Cell)>, Vec<(BlockKey, Cell)>);

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

// ---- dimensions --------------------------------------------------------------------

/// What a cube is built over.
#[derive(Debug, Clone, Default)]
pub struct Dims {
    pub kinds: Vec<String>,
    pub groups: Vec<String>,
    pub facets: Vec<(String, Vec<String>)>,
    pub bits_field: Option<(String, Vec<String>)>,
    /// Numeric fields read from the rows.
    pub base: Vec<String>,
    /// Derived `a/b` measures: (index of a, index of b, name).
    pub derived: Vec<(usize, usize, String)>,
    pub id_field: Option<String>,
    pub group_field: Option<String>,
    /// Range buckets per numeric field (v3).
    pub ranges: Vec<RangeSpec>,
    /// Filter fields with day x group cells (v3).
    pub extra: Vec<String>,
}

impl Dims {
    pub(crate) fn m(&self) -> usize {
        self.base.len() + self.derived.len()
    }
    pub(crate) fn w(&self) -> usize {
        self.bits_field.as_ref().map_or(0, |(_, v)| v.len().div_ceil(64))
    }
    /// Group slots: 0 is "no group".
    fn g(&self) -> usize {
        self.groups.len() + 1
    }
    /// Filter combinations: a mixed-radix number, digit 0 = value missing.
    /// Block slots: none, then each single filter value.
    fn s(&self) -> usize {
        1 + self.facets.iter().map(|(_, v)| v.len()).sum::<usize>()
    }
    pub(crate) fn measures(&self) -> Vec<String> {
        self.base.iter().cloned().chain(self.derived.iter().map(|(_, _, d)| d.clone())).collect()
    }
    pub(crate) fn derive(base: &[String], derived: &[String]) -> Vec<(usize, usize, String)> {
        derived
            .iter()
            .filter_map(|d| {
                let (a, b) = d.split_once('/')?;
                Some((base.iter().position(|m| m == a.trim())?, base.iter().position(|m| m == b.trim())?, d.clone()))
            })
            .collect()
    }
    /// Split filter fields into dimensions and the bitset field, as the cube does.
    fn split_filters(by_field: BTreeMap<String, Vec<String>>) -> (Fields, BitsField) {
        let facets = by_field.iter().filter(|(_, v)| v.len() <= LOW).map(|(f, v)| (f.clone(), v.clone())).collect();
        let bits = by_field
            .iter()
            .filter(|(_, v)| v.len() > LOW && v.len() <= BITS)
            .max_by_key(|(_, v)| v.len())
            .map(|(f, v)| (f.clone(), v.clone()));
        (facets, bits)
    }
}

// ---- flat accumulators -----------------------------------------------------------

/// Cells as flat arrays (no per-cell allocation).
#[derive(Debug, Clone)]
struct Acc {
    m: usize,
    w: usize,
    n: Vec<u64>,
    sum: Vec<f64>,
    min: Vec<f64>,
    max: Vec<f64>,
    has: Vec<u64>,
    bits: Vec<u64>,
}

impl Acc {
    fn new(m: usize, w: usize, cells: usize) -> Acc {
        let mut a = Acc { m, w, n: vec![], sum: vec![], min: vec![], max: vec![], has: vec![], bits: vec![] };
        a.grow(cells);
        a
    }

    /// Add `cells` empty cells; returns the first new index.
    fn grow(&mut self, cells: usize) -> usize {
        let base = self.n.len();
        let total = base + cells;
        self.n.resize(total, 0);
        self.sum.resize(total * self.m, 0.0);
        self.min.resize(total * self.m, f64::INFINITY);
        self.max.resize(total * self.m, f64::NEG_INFINITY);
        self.has.resize(total * self.m, 0);
        self.bits.resize(total * self.w, 0);
        base
    }

    #[inline]
    fn add(&mut self, i: usize, vals: &[Option<f64>], bit: Option<usize>) {
        self.n[i] += 1;
        let o = i * self.m;
        for (j, v) in vals.iter().enumerate() {
            if let Some(x) = *v {
                self.sum[o + j] += x;
                self.has[o + j] += 1;
                if x < self.min[o + j] {
                    self.min[o + j] = x;
                }
                if x > self.max[o + j] {
                    self.max[o + j] = x;
                }
            }
        }
        if let Some(b) = bit
            && self.w > 0
        {
            self.bits[i * self.w + b / 64] |= 1 << (b % 64);
        }
    }

    /// Merge cell `j` of `o` into cell `i`.
    #[inline]
    fn merge(&mut self, i: usize, o: &Acc, j: usize) {
        self.n[i] += o.n[j];
        let (a, b) = (i * self.m, j * o.m);
        for t in 0..self.m {
            self.sum[a + t] += o.sum[b + t];
            self.has[a + t] += o.has[b + t];
            self.min[a + t] = self.min[a + t].min(o.min[b + t]);
            self.max[a + t] = self.max[a + t].max(o.max[b + t]);
        }
        for t in 0..self.w.min(o.w) {
            self.bits[i * self.w + t] |= o.bits[j * o.w + t];
        }
    }

    /// Merge totals computed elsewhere (a database's GROUP BY) into cell `i`.
    #[allow(clippy::too_many_arguments)]
    #[cfg(feature = "duckdb")]
    fn merge_totals(&mut self, i: usize, n: u64, sum: &[f64], min: &[f64], max: &[f64], has: &[u64], bits: &[u64]) {
        self.n[i] += n;
        let a = i * self.m;
        for t in 0..self.m {
            self.sum[a + t] += sum[t];
            self.has[a + t] += has[t];
            self.min[a + t] = self.min[a + t].min(min[t]);
            self.max[a + t] = self.max[a + t].max(max[t]);
        }
        for (t, b) in bits.iter().enumerate().take(self.w) {
            self.bits[i * self.w + t] |= b;
        }
    }

    fn cell(&self, i: usize) -> Cell {
        let (a, b) = (i * self.m, (i + 1) * self.m);
        Cell {
            n: self.n[i],
            sum: self.sum[a..b].to_vec(),
            min: self.min[a..b].to_vec(),
            max: self.max[a..b].to_vec(),
            has: self.has[a..b].to_vec(),
            bits: self.bits[i * self.w..(i + 1) * self.w].to_vec(),
        }
    }
}

// ---- finest-grained totals ------------------------------------------------------------

/// The four finest groupings every cube cell is merged from.
#[derive(Debug, Clone)]
pub struct Grains {
    g: usize,
    s: usize,
    /// (kind, day) -> slot; slot * g in `dg`. Day "" = no date.
    days: HashMap<(u8, String), usize>,
    day_keys: Vec<(u8, String)>,
    dg: Acc,
    /// (day slot, combo) -> cell in `dc` (sparse: combinations multiply with joined fields).
    dc_ix: HashMap<(usize, usize), usize>,
    dc_keys: Vec<(usize, usize)>,
    dc: Acc,
    /// (kind, group, combo) -> cell in `gc`.
    gc_ix: HashMap<(u8, usize, usize), usize>,
    gc_keys: Vec<(u8, usize, usize)>,
    gc: Acc,
    /// (day slot, group, filter field, value) -> cell in `dgf` (learned day x group x filter cells).
    dgf_ix: HashMap<(usize, usize, usize, usize), usize>,
    dgf_keys: Vec<(usize, usize, usize, usize)>,
    dgf: Acc,
    /// (kind, block) -> slot; slot * s in `bs`.
    blocks: HashMap<(u8, u64), usize>,
    block_keys: Vec<(u8, u64)>,
    bs: Acc,
    pub records: u64,
    /// Highest id seen per kind.
    pub top_id: HashMap<u8, u64>,
    last_day: Option<((u8, String), usize)>,
    /// Range buckets: (measure index, origin, width, buckets).
    ranges: Vec<(usize, f64, f64, u64)>,
    /// Facets with day x group cells.
    extra_fi: Vec<usize>,
}

impl Grains {
    pub fn new(d: &Dims) -> Grains {
        let (m, w) = (d.m(), d.w());
        let ranges = d
            .ranges
            .iter()
            .filter_map(|r| Some((d.base.iter().position(|b| *b == r.field)?, r.origin, r.width, r.buckets as u64)))
            .collect();
        let extra_fi = d.extra.iter().filter_map(|f| d.facets.iter().position(|(n, _)| n == f)).collect();
        Grains {
            ranges,
            extra_fi,
            g: d.g(),
            s: d.s(),
            days: HashMap::new(),
            day_keys: Vec::new(),
            dg: Acc::new(m, w, 0),
            dc_ix: HashMap::new(),
            dc_keys: Vec::new(),
            dc: Acc::new(m, w, 0),
            gc_ix: HashMap::new(),
            gc_keys: Vec::new(),
            gc: Acc::new(m, w, 0),
            dgf_ix: HashMap::new(),
            dgf_keys: Vec::new(),
            dgf: Acc::new(m, w, 0),
            blocks: HashMap::new(),
            block_keys: Vec::new(),
            bs: Acc::new(m, w, 0),
            records: 0,
            top_id: HashMap::new(),
            last_day: None,
        }
    }

    fn day_slot(&mut self, k: u8, day: &str) -> usize {
        if let Some(((lk, ld), slot)) = &self.last_day
            && *lk == k
            && ld == day
        {
            return *slot;
        }
        let key = (k, day.to_string());
        let slot = match self.days.get(&key) {
            Some(s) => *s,
            None => {
                let s = self.day_keys.len();
                self.days.insert(key.clone(), s);
                self.day_keys.push(key.clone());
                self.dg.grow(self.g);
                s
            }
        };
        self.last_day = Some((key, slot));
        slot
    }

    fn dc_cell(&mut self, slot: usize, combo: usize) -> usize {
        match self.dc_ix.get(&(slot, combo)) {
            Some(i) => *i,
            None => {
                let i = self.dc.grow(1);
                self.dc_ix.insert((slot, combo), i);
                self.dc_keys.push((slot, combo));
                i
            }
        }
    }

    fn gc_cell(&mut self, k: u8, g: usize, combo: usize) -> usize {
        match self.gc_ix.get(&(k, g, combo)) {
            Some(i) => *i,
            None => {
                let i = self.gc.grow(1);
                self.gc_ix.insert((k, g, combo), i);
                self.gc_keys.push((k, g, combo));
                i
            }
        }
    }

    fn dgf_cell(&mut self, key: (usize, usize, usize, usize)) -> usize {
        match self.dgf_ix.get(&key) {
            Some(i) => *i,
            None => {
                let i = self.dgf.grow(1);
                self.dgf_ix.insert(key, i);
                self.dgf_keys.push(key);
                i
            }
        }
    }

    fn block_slot(&mut self, k: u8, b: u64) -> usize {
        match self.blocks.get(&(k, b)) {
            Some(s) => *s,
            None => {
                let s = self.block_keys.len();
                self.blocks.insert((k, b), s);
                self.block_keys.push((k, b));
                self.bs.grow(self.s);
                s
            }
        }
    }

    /// One record. `digits[f]`: filter value index + 1, or 0 when missing;
    /// `singles[f]`: the block slot offset of facet f's first value.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add(
        &mut self,
        k: u8,
        group: usize,
        day: &str,
        combo: usize,
        digits: &[usize],
        singles: &[usize],
        vals: &[Option<f64>],
        bit: Option<usize>,
        id: Option<u64>,
    ) {
        self.records += 1;
        let slot = self.day_slot(k, day);
        self.dg.add(slot * self.g + group, vals, bit);
        let i = self.dc_cell(slot, combo);
        self.dc.add(i, vals, bit);
        let i = self.gc_cell(k, group, combo);
        self.gc.add(i, vals, bit);
        if let Some(id) = id.filter(|i| *i >= 1) {
            let top = self.top_id.entry(k).or_insert(0);
            *top = (*top).max(id);
            let b = self.block_slot(k, (id - 1) / BLOCK) * self.s;
            self.bs.add(b, vals, bit);
            for (f, d) in digits.iter().enumerate() {
                if *d > 0 {
                    self.bs.add(b + singles[f] + d - 1, vals, bit);
                }
            }
        }
        for ri in 0..self.ranges.len() {
            let (mi, origin, width, n) = self.ranges[ri];
            let Some(x) = vals[mi] else { continue };
            let bucket = (((x - origin) / width).floor() + 1.0).clamp(0.0, (n + 1) as f64) as u64;
            let b = self.block_slot(k, RANGE_BASE | ((ri as u64) << 32) | bucket) * self.s;
            self.bs.add(b, vals, bit);
            for (f, d) in digits.iter().enumerate() {
                if *d > 0 {
                    self.bs.add(b + singles[f] + d - 1, vals, bit);
                }
            }
        }
        if group > 0 {
            for e in 0..self.extra_fi.len() {
                let fi = self.extra_fi[e];
                if digits[fi] > 0 {
                    let i = self.dgf_cell((slot, group, fi, digits[fi] - 1));
                    self.dgf.add(i, vals, bit);
                }
            }
        }
    }

    /// Merge another partial (from another thread).
    pub(crate) fn absorb(&mut self, o: Grains) {
        self.records += o.records;
        for (k, v) in o.top_id {
            let t = self.top_id.entry(k).or_insert(0);
            *t = (*t).max(v);
        }
        let mut slots = Vec::with_capacity(o.day_keys.len());
        for (slot, (k, day)) in o.day_keys.iter().enumerate() {
            let mine = self.day_slot(*k, day);
            slots.push(mine);
            for g in 0..self.g {
                self.dg.merge(mine * self.g + g, &o.dg, slot * o.g + g);
            }
        }
        for (j, (slot, combo)) in o.dc_keys.iter().enumerate() {
            let i = self.dc_cell(slots[*slot], *combo);
            self.dc.merge(i, &o.dc, j);
        }
        for (j, (k, g, combo)) in o.gc_keys.iter().enumerate() {
            let i = self.gc_cell(*k, *g, *combo);
            self.gc.merge(i, &o.gc, j);
        }
        for (j, (slot, g, f, v)) in o.dgf_keys.iter().enumerate() {
            let i = self.dgf_cell((slots[*slot], *g, *f, *v));
            self.dgf.merge(i, &o.dgf, j);
        }
        for (slot, (k, b)) in o.block_keys.iter().enumerate() {
            let mine = self.block_slot(*k, *b);
            for s in 0..self.s {
                self.bs.merge(mine * self.s + s, &o.bs, slot * o.s + s);
            }
        }
    }
}

// ---- assembling cells ---------------------------------------------------------------------

/// Condition ids a filter combination contributes to: none, each value, each pair.
fn cids_of(combo: usize, d: &Dims, conds: &Conds) -> Vec<u32> {
    let mut present = Vec::with_capacity(d.facets.len());
    let mut rest = combo;
    for (f, (_, vals)) in d.facets.iter().enumerate() {
        let radix = vals.len() + 1;
        let digit = rest % radix;
        rest /= radix;
        if digit > 0 {
            present.push((f, digit - 1));
        }
    }
    let mut out = vec![0];
    out.extend(present.iter().map(|fv| conds.single[fv]));
    for i in 0..present.len() {
        for j in i + 1..present.len() {
            let ((f, v), (g, w)) = (present[i], present[j]);
            out.push(conds.pair[&(f, v, g, w)]);
        }
    }
    out
}

/// Cells from finest-grained totals. `days`: the schema's day order.
fn assemble(d: &Dims, gr: &Grains, days: &[String]) -> Assembled {
    let conds = Conds::new(&d.facets);
    let day_ix: HashMap<&str, u32> = days.iter().enumerate().map(|(i, s)| (s.as_str(), i as u32 + 1)).collect();
    let (m, w) = (d.m(), d.w());
    let mut index: HashMap<Key, usize> = HashMap::new();
    let mut out = Acc::new(m, w, 0);
    let mut target = |key: Key, out: &mut Acc| -> usize { *index.entry(key).or_insert_with(|| out.grow(1)) };
    let mut cids_cache: HashMap<usize, Vec<u32>> = HashMap::new();
    let mut cids = |c: usize| -> Vec<u32> { cids_cache.entry(c).or_insert_with(|| cids_of(c, d, &conds)).clone() };
    let slot_t: Vec<Option<u32>> = gr.day_keys.iter().map(|(_, day)| day_ix.get(day.as_str()).copied()).collect();
    for (slot, (k, _)) in gr.day_keys.iter().enumerate() {
        if let Some(t) = slot_t[slot] {
            for g in 1..gr.g {
                let i = slot * gr.g + g;
                if gr.dg.n[i] > 0 {
                    let o = target((*k, t, g as u32, 0), &mut out);
                    out.merge(o, &gr.dg, i);
                }
            }
        }
    }
    for (i, (slot, combo)) in gr.dc_keys.iter().enumerate() {
        let k = gr.day_keys[*slot].0;
        for cid in cids(*combo) {
            if let Some(t) = slot_t[*slot] {
                let o = target((k, t, 0, cid), &mut out);
                out.merge(o, &gr.dc, i);
            }
            let o = target((k, 0, 0, cid), &mut out);
            out.merge(o, &gr.dc, i);
        }
    }
    for (i, (k, g, combo)) in gr.gc_keys.iter().enumerate() {
        if *g == 0 {
            continue;
        }
        for cid in cids(*combo) {
            let o = target((*k, 0, *g as u32, cid), &mut out);
            out.merge(o, &gr.gc, i);
        }
    }
    for (i, (slot, g, f, v)) in gr.dgf_keys.iter().enumerate() {
        if let (Some(t), true) = (slot_t[*slot], *g > 0) {
            let k = gr.day_keys[*slot].0;
            let o = target((k, t, *g as u32, conds.single[&(*f, *v)]), &mut out);
            out.merge(o, &gr.dgf, i);
        }
    }
    let mut cells: Vec<(Key, Cell)> = index.into_iter().map(|(key, i)| (key, out.cell(i))).collect();
    cells.sort_by_key(|(key, _)| pack(key.0, key.1 as u64, key.2, key.3));
    // Blocks: slot 0 = none, then single values.
    let mut singles = Vec::new();
    for (f, (_, vals)) in d.facets.iter().enumerate() {
        for v in 0..vals.len() {
            singles.push(conds.single[&(f, v)]);
        }
    }
    let mut blocks = Vec::new();
    for (slot, (k, b)) in gr.block_keys.iter().enumerate() {
        for s in 0..gr.s {
            let i = slot * gr.s + s;
            if gr.bs.n[i] > 0 {
                blocks.push(((*k, *b, if s == 0 { 0 } else { singles[s - 1] }), gr.bs.cell(i)));
            }
        }
    }
    blocks.sort_by_key(|(key, _)| pack(key.0, key.1, 0, key.2));
    (cells, blocks)
}

fn pack(k: u8, t: u64, g: u32, c: u32) -> u128 {
    ((k as u128) << 120) | ((t as u128) << 64) | ((g as u128) << 32) | c as u128
}

pub(crate) fn finish(d: &Dims, gr: &Grains, started: Instant, mut days: Vec<String>) -> Cube {
    if days.is_empty() {
        let set: HashSet<&str> = gr.day_keys.iter().map(|(_, s)| s.as_str()).filter(|s| !s.is_empty()).collect();
        days = set.into_iter().map(String::from).collect();
        days.sort();
    }
    let (cells, blocks) = assemble(d, gr, &days);
    let watermark = gr.top_id.iter().map(|(k, v)| (d.kinds[*k as usize].clone(), *v)).collect();
    let mut cube = Cube {
        schema: Schema {
            kinds: d.kinds.clone(),
            groups: d.groups.clone(),
            days,
            facets: d.facets.clone(),
            bits_field: d.bits_field.clone(),
            measures: d.measures(),
            id_field: d.id_field.clone(),
            group_field: d.group_field.clone(),
            records: gr.records,
            build_ms: started.elapsed().as_millis() as u64,
            watermark,
            ranges: d.ranges.clone(),
            extra: d.extra.clone(),
            ..Default::default()
        },
        cells,
        blocks,
        ..Default::default()
    };
    cube.index();
    cube
}

// ---- native parallel build from a Leviathan index -------------------------------------

fn json_path(field: &str) -> String {
    format!("$.\"{}\"", field.replace('"', ""))
}

fn text(v: ValueRef<'_>) -> Option<String> {
    match v {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(i.to_string()),
        ValueRef::Real(f) => Some(f.to_string()),
        ValueRef::Text(t) => Some(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(_) => None,
    }
}

fn real(v: ValueRef<'_>) -> Option<f64> {
    match v {
        ValueRef::Integer(i) => Some(i as f64),
        ValueRef::Real(f) => Some(f),
        ValueRef::Text(t) => std::str::from_utf8(t).ok()?.trim().parse().ok(),
        _ => None,
    }
}

/// Dimensions of a Leviathan index (as the cube reads them).
pub fn leviathan_dims(conn: &Connection, derived: &[String]) -> Result<Dims, String> {
    let meta = |key: &str| -> Option<String> {
        conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)).ok()
    };
    let config: Value = meta("config").and_then(|c| serde_json::from_str(&c).ok()).unwrap_or(Value::Null);
    let field_of = |name: &str| -> Option<String> {
        config["fields"][name]
            .as_str()
            .map(String::from)
            .or_else(|| config["kinds"].as_array()?.iter().find_map(|k| k["fields"][name].as_str().map(String::from)))
    };
    let (group_field, id_field) = (field_of("group"), field_of("id"));
    let mut by_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut stmt = conn.prepare("SELECT field, value FROM facets ORDER BY field, value").map_err(err)?;
    for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).map_err(err)? {
        let (f, v) = row.map_err(err)?;
        by_field.entry(f).or_default().push(v);
    }
    let kinds = by_field.remove("_kind").unwrap_or_default();
    let skip: Vec<String> = by_field.keys().cloned().chain(group_field.clone()).chain(id_field.clone()).collect();
    let base: Vec<String> = crate::digest::numeric_fields_of(conn)?.into_iter().filter(|f| !skip.contains(f)).collect();
    let (facets, bits_field) = Dims::split_filters(by_field);
    let mut stmt = conn.prepare("SELECT key FROM groups ORDER BY key").map_err(err)?;
    let groups: Vec<String> = stmt.query_map([], |r| r.get(0)).map_err(err)?.collect::<Result<_, _>>().map_err(err)?;
    let derived = Dims::derive(&base, derived);
    Ok(Dims {
        kinds,
        groups,
        facets,
        bits_field,
        base,
        derived,
        id_field,
        group_field,
        ranges: Vec::new(),
        extra: Vec::new(),
    })
}

/// Build from a Leviathan index with `threads` readers over rowid ranges.
/// `below`: only records with an id at most this (for incremental tests).
pub fn build_native(index: &Path, derived: &[String], threads: usize, below: Option<u64>) -> Result<Cube, String> {
    let started = Instant::now();
    let open = || {
        Connection::open_with_flags(index, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .map_err(err)
    };
    let conn = open()?;
    let d = leviathan_dims(&conn, derived)?;
    let max_rowid: i64 =
        conn.query_row("SELECT coalesce(max(rowid), 0) FROM records", [], |r| r.get(0)).map_err(err)?;
    drop(conn);
    let mut cols = vec!["substr(id, 1, instr(id, ':') - 1)".to_string(), "grp".into(), "substr(date, 1, 10)".into()];
    cols.extend(d.facets.iter().map(|(f, _)| format!("json_extract(doc, '{}')", json_path(f))));
    cols.push(d.bits_field.as_ref().map_or("NULL".into(), |(f, _)| format!("json_extract(doc, '{}')", json_path(f))));
    cols.extend(d.base.iter().map(|f| format!("json_extract(doc, '{}')", json_path(f))));
    cols.push(d.id_field.as_ref().map_or("NULL".into(), |f| format!("json_extract(doc, '{}')", json_path(f))));
    let sql = format!("SELECT {} FROM records WHERE rowid BETWEEN ?1 AND ?2", cols.join(", "));
    let threads = threads.max(1);
    let chunk = (max_rowid / threads as i64) + 1;
    let partials: Vec<Result<Grains, String>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let (d, sql) = (&d, &sql);
                scope.spawn(move || -> Result<Grains, String> {
                    let conn = open()?;
                    let mut gr = Grains::new(d);
                    scan(&conn, sql, t as i64 * chunk + 1, (t as i64 + 1) * chunk, d, &mut gr, below)?;
                    Ok(gr)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err("a reader thread panicked".into()))).collect()
    });
    let mut all: Option<Grains> = None;
    for p in partials {
        let p = p?;
        match all.as_mut() {
            None => all = Some(p),
            Some(a) => a.absorb(p),
        }
    }
    let gr = all.unwrap_or_else(|| Grains::new(&d));
    Ok(finish(&d, &gr, started, Vec::new()))
}

/// Lookups from a row's text values to dimension indices.
pub(crate) struct Lookups<'a> {
    pub(crate) kinds: HashMap<&'a str, u8>,
    pub(crate) groups: HashMap<&'a str, usize>,
    pub(crate) facets: Vec<HashMap<&'a str, usize>>,
    pub(crate) bits: HashMap<&'a str, usize>,
    pub(crate) radix: Vec<usize>,
    pub(crate) singles: Vec<usize>,
}

impl<'a> Lookups<'a> {
    pub(crate) fn new(d: &'a Dims) -> Lookups<'a> {
        let mut singles = Vec::new();
        let mut off = 1;
        for (_, v) in &d.facets {
            singles.push(off);
            off += v.len();
        }
        Lookups {
            kinds: d.kinds.iter().enumerate().map(|(i, k)| (k.as_str(), i as u8)).collect(),
            groups: d.groups.iter().enumerate().map(|(i, g)| (g.as_str(), i + 1)).collect(),
            facets: d
                .facets
                .iter()
                .map(|(_, v)| v.iter().enumerate().map(|(i, x)| (x.as_str(), i)).collect())
                .collect(),
            bits: d
                .bits_field
                .as_ref()
                .map(|(_, v)| v.iter().enumerate().map(|(i, x)| (x.as_str(), i)).collect())
                .unwrap_or_default(),
            radix: d.facets.iter().map(|(_, v)| v.len() + 1).collect(),
            singles,
        }
    }

    pub(crate) fn combo(&self, values: &[Option<String>], digits: &mut [usize]) -> usize {
        let (mut combo, mut mult) = (0, 1);
        for (f, v) in values.iter().enumerate() {
            let digit = v.as_deref().and_then(|x| self.facets[f].get(x)).map_or(0, |i| i + 1);
            digits[f] = digit;
            combo += digit * mult;
            mult *= self.radix[f];
        }
        combo
    }
}

fn scan(
    conn: &Connection,
    sql: &str,
    lo: i64,
    hi: i64,
    d: &Dims,
    gr: &mut Grains,
    below: Option<u64>,
) -> Result<(), String> {
    let lk = Lookups::new(d);
    let nf = d.facets.len();
    let nb = d.base.len();
    let mut stmt = conn.prepare(sql).map_err(err)?;
    let mut rows = stmt.query([lo, hi]).map_err(err)?;
    let mut vals: Vec<Option<f64>> = vec![None; d.m()];
    let mut fvals: Vec<Option<String>> = vec![None; nf];
    let mut digits = vec![0usize; nf];
    while let Some(row) = rows.next().map_err(err)? {
        let kind = text(row.get_ref(0).map_err(err)?);
        let Some(k) = kind.as_deref().and_then(|x| lk.kinds.get(x)).copied() else { continue };
        let id = real(row.get_ref(3 + nf + 1 + nb).map_err(err)?).map(|x| x as u64);
        if let (Some(b), Some(i)) = (below, id)
            && i > b
        {
            continue;
        }
        let group = text(row.get_ref(1).map_err(err)?).and_then(|g| lk.groups.get(g.as_str()).copied()).unwrap_or(0);
        let day = text(row.get_ref(2).map_err(err)?).unwrap_or_default();
        for (f, slot) in fvals.iter_mut().enumerate() {
            *slot = text(row.get_ref(3 + f).map_err(err)?);
        }
        let combo = lk.combo(&fvals, &mut digits);
        let bit = text(row.get_ref(3 + nf).map_err(err)?).and_then(|b| lk.bits.get(b.as_str()).copied());
        for (j, v) in vals.iter_mut().take(nb).enumerate() {
            *v = real(row.get_ref(3 + nf + 1 + j).map_err(err)?);
        }
        for (j, (a, b, _)) in d.derived.iter().enumerate() {
            vals[nb + j] = match (vals[*a], vals[*b]) {
                (Some(x), Some(y)) if y != 0.0 => Some(x / y),
                _ => None,
            };
        }
        gr.add(k, group, &day, combo, &digits, &lk.singles, &vals, bit, id);
    }
    Ok(())
}

// ---- the database adds up (DuckDB) ----------------------------------------------------

/// Plain SQL tables with the same data (one kind per table).
#[derive(Debug, Clone)]
pub struct SqlSpec {
    pub tables: Vec<String>,
    pub group: String,
    pub date: String,
    pub id: String,
    pub filters: Vec<String>,
    pub measures: Vec<String>,
    pub derived: Vec<String>,
    /// Dimension tables joined in at build time: their fields become cube fields.
    pub joins: Vec<Join>,
    /// Range buckets per numeric field (v3).
    pub ranges: Vec<RangeSpec>,
    /// Filter fields that also get day x group cells (v3).
    pub extra: Vec<String>,
}

/// `LEFT JOIN table ON <fact>.on = table.key`, adding each of `fields` as `<prefix>_<field>`.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct Join {
    pub table: String,
    pub on: String,
    pub key: String,
    pub fields: Vec<String>,
    pub prefix: String,
}

#[cfg(feature = "duckdb")]
mod duck {
    use super::*;
    use duckdb::{AccessMode, Config, Connection as Duck};

    fn open(db: &Path) -> Result<Duck, String> {
        Duck::open_with_flags(db, Config::default().access_mode(AccessMode::ReadOnly).map_err(err)?).map_err(err)
    }

    fn union(spec: &SqlSpec, above: &BTreeMap<String, u64>, below: Option<u64>) -> String {
        spec.tables
            .iter()
            .map(|t| {
                let mut wh = Vec::new();
                if let Some(w) = above.get(t) {
                    wh.push(format!("{} > {w}", spec.id));
                }
                if let Some(b) = below {
                    wh.push(format!("{} <= {b}", spec.id));
                }
                let wh = if wh.is_empty() { String::new() } else { format!(" WHERE {}", wh.join(" AND ")) };
                let mut cols = vec![format!("'{t}' AS kind"), "f.*".to_string()];
                let mut joins = String::new();
                for (i, j) in spec.joins.iter().enumerate() {
                    for field in &j.fields {
                        cols.push(format!(
                            "j{i}.\"{field}\" AS {}_{}",
                            j.prefix,
                            field.to_lowercase().replace(' ', "_")
                        ));
                    }
                    joins.push_str(&format!(" LEFT JOIN {} AS j{i} ON f.{} = j{i}.\"{}\"", j.table, j.on, j.key));
                }
                format!(
                    "SELECT {} FROM {t} AS f{joins}{}",
                    cols.join(", "),
                    wh.replace(" WHERE ", " WHERE f.").replace(" AND ", " AND f.")
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ")
    }

    fn distinct(conn: &Duck, spec: &SqlSpec, col: &str, above: &BTreeMap<String, u64>) -> Result<Vec<String>, String> {
        let u = union(spec, above, None);
        let mut stmt = conn
            .prepare(&format!(
                "SELECT DISTINCT CAST({col} AS VARCHAR) AS v FROM ({u}) WHERE {col} IS NOT NULL ORDER BY v"
            ))
            .map_err(err)?;
        let mut rows = stmt.query([]).map_err(err)?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(err)? {
            out.push(r.get::<_, String>(0).map_err(err)?);
        }
        Ok(out)
    }

    /// The dimensions of the tables; `keep` (an existing cube) fixes the
    /// order of values it already has, new ones are appended.
    pub fn dims(conn: &Duck, spec: &SqlSpec, keep: Option<&Schema>) -> Result<Dims, String> {
        // When updating, only new rows can bring new values.
        let above = keep.map(|s| s.watermark.clone()).unwrap_or_default();
        let merge = |old: &[String], new: Vec<String>| -> Vec<String> {
            let mut out = old.to_vec();
            for v in new {
                if !out.contains(&v) {
                    out.push(v);
                }
            }
            out
        };
        let mut by_field = BTreeMap::new();
        for f in &spec.filters {
            let vals = distinct(conn, spec, f, &above)?;
            let old = keep.and_then(|s| {
                s.facets
                    .iter()
                    .find(|(n, _)| n == f)
                    .map(|(_, v)| v.clone())
                    .or_else(|| s.bits_field.as_ref().filter(|(n, _)| n == f).map(|(_, v)| v.clone()))
            });
            by_field.insert(f.clone(), merge(old.as_deref().unwrap_or(&[]), vals));
        }
        let (facets, bits_field) = Dims::split_filters(by_field);
        let groups =
            merge(keep.map(|s| s.groups.as_slice()).unwrap_or(&[]), distinct(conn, spec, &spec.group, &above)?);
        let kinds = merge(keep.map(|s| s.kinds.as_slice()).unwrap_or(&[]), spec.tables.clone());
        let derived = Dims::derive(&spec.measures, &spec.derived);
        Ok(Dims {
            kinds,
            groups,
            facets,
            bits_field,
            base: spec.measures.clone(),
            derived,
            id_field: Some(spec.id.clone()),
            group_field: Some(spec.group.clone()),
            ranges: spec.ranges.iter().filter(|r| spec.measures.contains(&r.field)).cloned().collect(),
            extra: spec.extra.clone(),
        })
    }

    /// The four finest groupings, added up by DuckDB.
    pub fn grains(
        conn: &Duck,
        spec: &SqlSpec,
        d: &Dims,
        above: &BTreeMap<String, u64>,
        below: Option<u64>,
    ) -> Result<Grains, String> {
        let lk = Lookups::new(d);
        let mut gr = Grains::new(d);
        let nf = d.facets.len();
        let m = d.m();
        let w = d.w();
        let fcols: Vec<String> = (0..nf).map(|i| format!("f{i}")).collect();
        let mut select = vec![
            "kind".to_string(),
            format!("CAST({} AS VARCHAR) AS grp", spec.group),
            format!("substr(CAST({} AS VARCHAR), 1, 10) AS day", spec.date),
            format!("{} AS rid", spec.id),
        ];
        for (i, (f, _)) in d.facets.iter().enumerate() {
            select.push(format!("CAST({f} AS VARCHAR) AS f{i}"));
        }
        select.push(
            d.bits_field.as_ref().map_or("NULL::VARCHAR AS bv".into(), |(f, _)| format!("CAST({f} AS VARCHAR) AS bv")),
        );
        let mut measures = Vec::new();
        for (i, f) in d.base.iter().enumerate() {
            select.push(format!("CAST({f} AS DOUBLE) AS m{i}"));
            measures.push(format!("m{i}"));
        }
        for (j, (a, b, _)) in d.derived.iter().enumerate() {
            select.push(format!(
                "CAST({} AS DOUBLE) / NULLIF(CAST({} AS DOUBLE), 0) AS m{}",
                d.base[*a],
                d.base[*b],
                d.base.len() + j
            ));
            measures.push(format!("m{}", d.base.len() + j));
        }
        let bm = match &d.bits_field {
            Some((_, vals)) if !vals.is_empty() => format!(
                "(VALUES {}) AS bm(v, bi)",
                vals.iter()
                    .enumerate()
                    .map(|(i, v)| format!("('{}', {i})", v.replace('\'', "''")))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            _ => "(SELECT NULL::VARCHAR AS v, NULL::INTEGER AS bi) AS bm".into(),
        };
        let src = format!(
            "SELECT s.*, bm.bi FROM (SELECT {} FROM ({})) AS s LEFT JOIN {bm} ON s.bv = bm.v",
            select.join(", "),
            union(spec, above, below)
        );
        let mut aggs = vec!["count(*)".to_string()];
        for mc in &measures {
            aggs.push(format!("count({mc})"));
            aggs.push(format!("coalesce(sum({mc}), 0)"));
            aggs.push(format!("coalesce(min({mc}), 'inf'::DOUBLE)"));
            aggs.push(format!("coalesce(max({mc}), '-inf'::DOUBLE)"));
        }
        for i in 0..w {
            aggs.push(format!(
                "bit_or(CASE WHEN bi >= {lo} AND bi < {hi} THEN (1::UBIGINT << CAST(bi - {lo} AS INTEGER)) ELSE 0::UBIGINT END)",
                lo = i * 64,
                hi = (i + 1) * 64
            ));
        }
        let mut groupings: Vec<(String, Vec<String>)> = vec![
            ("dg".into(), vec!["kind".into(), "day".into(), "grp".into()]),
            ("dc".into(), [vec!["kind".to_string(), "day".to_string()], fcols.clone()].concat()),
            ("gc".into(), [vec!["kind".to_string(), "grp".to_string()], fcols.clone()].concat()),
            ("bc".into(), [vec!["kind".to_string(), format!("(rid - 1) // {BLOCK} AS blk")], fcols.clone()].concat()),
        ];
        // Range buckets: 0 below the origin, 1..=n inside, n + 1 above.
        for (ri, r) in d.ranges.iter().enumerate() {
            let mi = d.base.iter().position(|b| *b == r.field).unwrap_or(0);
            groupings.push((
                format!("rg{ri}"),
                [
                    vec![
                        "kind".to_string(),
                        format!(
                            "LEAST(GREATEST(CAST(floor((m{mi} - {}) / {}) AS BIGINT) + 1, 0), {}) AS blk",
                            r.origin,
                            r.width,
                            r.buckets + 1
                        ),
                    ],
                    fcols.clone(),
                ]
                .concat(),
            ));
        }
        // Learned day x group x filter cells.
        for f in &d.extra {
            if let Some(fi) = d.facets.iter().position(|(n, _)| n == f) {
                groupings.push((format!("dgf{fi}"), vec!["kind".into(), "day".into(), "grp".into(), format!("f{fi}")]));
            }
        }
        let mut digits = vec![0usize; nf];
        let (mut sum, mut min, mut max, mut has, mut bits) =
            (vec![0.0; m], vec![0.0; m], vec![0.0; m], vec![0u64; m], vec![0u64; w]);
        for (name, keys) in groupings.iter() {
            let name = name.as_str();
            let key_names: Vec<String> =
                keys.iter().map(|k| k.rsplit(" AS ").next().unwrap_or(k).to_string()).collect();
            let sql = format!(
                "SELECT {}, {} FROM ({src}) GROUP BY {}",
                keys.join(", "),
                aggs.join(", "),
                key_names.join(", ")
            );
            let mut stmt = conn.prepare(&sql).map_err(err)?;
            let mut rows = stmt.query([]).map_err(err)?;
            let nk = keys.len();
            while let Some(r) = rows.next().map_err(err)? {
                let kind: String = r.get(0).map_err(err)?;
                let Some(k) = lk.kinds.get(kind.as_str()).copied() else { continue };
                let n: i64 = r.get(nk).map_err(err)?;
                for t in 0..m {
                    let base = nk + 1 + t * 4;
                    has[t] = r.get::<_, i64>(base).map_err(err)? as u64;
                    sum[t] = r.get(base + 1).map_err(err)?;
                    min[t] = r.get(base + 2).map_err(err)?;
                    max[t] = r.get(base + 3).map_err(err)?;
                }
                for (t, slot) in bits.iter_mut().enumerate() {
                    *slot = r.get::<_, Option<u64>>(nk + 1 + m * 4 + t).map_err(err)?.unwrap_or(0);
                }
                let combo_at = |start: usize, digits: &mut [usize]| -> Result<usize, String> {
                    let mut fv = Vec::with_capacity(nf);
                    for f in 0..nf {
                        fv.push(r.get::<_, Option<String>>(start + f).map_err(err)?);
                    }
                    Ok(lk.combo(&fv, digits))
                };
                match name {
                    "dg" => {
                        let day: Option<String> = r.get(1).map_err(err)?;
                        let grp: Option<String> = r.get(2).map_err(err)?;
                        let g = grp.as_deref().and_then(|x| lk.groups.get(x)).copied().unwrap_or(0);
                        let slot = gr.day_slot(k, day.as_deref().unwrap_or(""));
                        gr.dg.merge_totals(slot * gr.g + g, n as u64, &sum, &min, &max, &has, &bits);
                        gr.records += n as u64;
                    }
                    "dc" => {
                        let day: Option<String> = r.get(1).map_err(err)?;
                        let combo = combo_at(2, &mut digits)?;
                        let slot = gr.day_slot(k, day.as_deref().unwrap_or(""));
                        let i = gr.dc_cell(slot, combo);
                        gr.dc.merge_totals(i, n as u64, &sum, &min, &max, &has, &bits);
                    }
                    "gc" => {
                        let grp: Option<String> = r.get(1).map_err(err)?;
                        let g = grp.as_deref().and_then(|x| lk.groups.get(x)).copied().unwrap_or(0);
                        let combo = combo_at(2, &mut digits)?;
                        let i = gr.gc_cell(k, g, combo);
                        gr.gc.merge_totals(i, n as u64, &sum, &min, &max, &has, &bits);
                    }
                    n_ if n_.starts_with("dgf") => {
                        let fi: usize = n_[3..].parse().unwrap_or(0);
                        let day: Option<String> = r.get(1).map_err(err)?;
                        let grp: Option<String> = r.get(2).map_err(err)?;
                        let val: Option<String> = r.get(3).map_err(err)?;
                        let g = grp.as_deref().and_then(|x| lk.groups.get(x)).copied().unwrap_or(0);
                        let Some(v) = val.as_deref().and_then(|x| lk.facets[fi].get(x)).copied() else { continue };
                        let slot = gr.day_slot(k, day.as_deref().unwrap_or(""));
                        let i = gr.dgf_cell((slot, g, fi, v));
                        gr.dgf.merge_totals(i, n as u64, &sum, &min, &max, &has, &bits);
                    }
                    _ => {
                        let blk: Option<i64> = r.get(1).map_err(err)?;
                        let Some(blk) = blk.filter(|b| *b >= 0) else { continue };
                        combo_at(2, &mut digits)?;
                        let blk = match name.strip_prefix("rg") {
                            Some(ri) => RANGE_BASE | (ri.parse::<u64>().unwrap_or(0) << 32) | blk as u64,
                            None => blk as u64,
                        };
                        let b = gr.block_slot(k, blk) * gr.s;
                        gr.bs.merge_totals(b, n as u64, &sum, &min, &max, &has, &bits);
                        for (f, dg) in digits.iter().enumerate() {
                            if *dg > 0 {
                                gr.bs.merge_totals(b + lk.singles[f] + dg - 1, n as u64, &sum, &min, &max, &has, &bits);
                            }
                        }
                    }
                }
            }
        }
        let u = union(spec, above, below);
        let mut stmt = conn.prepare(&format!("SELECT kind, max({}) FROM ({u}) GROUP BY kind", spec.id)).map_err(err)?;
        let mut rows = stmt.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            let kind: String = r.get(0).map_err(err)?;
            let top: Option<i64> = r.get(1).map_err(err)?;
            if let (Some(k), Some(t)) = (lk.kinds.get(kind.as_str()), top) {
                gr.top_id.insert(*k, t as u64);
            }
        }
        Ok(gr)
    }

    /// Rows above the watermark, over all tables.
    pub fn new_rows(db: &Path, spec: &SqlSpec, watermark: &BTreeMap<String, u64>) -> Result<u64, String> {
        new_rows_conn(&open(db)?, spec, watermark)
    }

    pub fn new_rows_conn(conn: &Duck, spec: &SqlSpec, watermark: &BTreeMap<String, u64>) -> Result<u64, String> {
        let mut total = 0u64;
        for t in &spec.tables {
            let w = watermark.get(t).copied().unwrap_or(0);
            let n: i64 = conn
                .query_row(&format!("SELECT count(*) FROM {t} WHERE {} > {w}", spec.id), [], |r| r.get(0))
                .map_err(err)?;
            total += n as u64;
        }
        Ok(total)
    }

    pub fn build(db: &Path, spec: &SqlSpec, below: Option<u64>) -> Result<Cube, String> {
        build_conn(&open(db)?, spec, below)
    }

    pub fn build_conn(conn: &Duck, spec: &SqlSpec, below: Option<u64>) -> Result<Cube, String> {
        let started = Instant::now();
        let d = dims(conn, spec, None)?;
        let gr = grains(conn, spec, &d, &BTreeMap::new(), below)?;
        Ok(finish(&d, &gr, started, Vec::new()))
    }

    /// Add the rows above the cube's watermark to it.
    pub fn update(file: &Path, db: &Path, spec: &SqlSpec) -> Result<(Cube, u64), String> {
        update_conn(file, &open(db)?, spec)
    }

    pub fn update_conn(file: &Path, conn: &Duck, spec: &SqlSpec) -> Result<(Cube, u64), String> {
        let started = Instant::now();
        let old = Cube::load(file)?;
        let d = dims(conn, spec, Some(&old.schema))?;
        let gr = grains(conn, spec, &d, &old.schema.watermark, None)?;
        let added = gr.records;
        Ok((merge_update(old, &d, &gr, started), added))
    }
}

/// An existing cube plus the totals of new rows (`d`: the old dimensions
/// with new values appended).
pub(crate) fn merge_update(old: Cube, d: &Dims, gr: &Grains, started: Instant) -> Cube {
    let added = gr.records;
    // New days go after the existing ones, so existing keys keep their days.
    let mut days = old.schema.days.clone();
    let mut new_days: Vec<String> = gr
        .day_keys
        .iter()
        .map(|(_, s)| s.clone())
        .filter(|s| !s.is_empty() && !old.schema.days.contains(s))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    new_days.sort();
    days.extend(new_days);
    let (cells, blocks) = assemble(d, gr, &days);
    // Existing cells, re-keyed to the (possibly longer) value lists.
    let remap = remap_conds(&old.schema.facets, &d.facets);
    let mut merged: HashMap<Key, Cell> = HashMap::new();
    let mut merged_blocks: HashMap<BlockKey, Cell> = HashMap::new();
    if let Some(m) = &old.mapped {
        for (key, cell) in m.all_cells() {
            merged.insert((key.0, key.1, key.2, remap[key.3 as usize]), widen(cell, d.w()));
        }
        for (key, cell) in m.all_blocks() {
            merged_blocks.insert((key.0, key.1, remap[key.2 as usize]), widen(cell, d.w()));
        }
    } else {
        for (key, cell) in old.cells {
            merged.insert((key.0, key.1, key.2, remap[key.3 as usize]), widen(cell, d.w()));
        }
        for (key, cell) in old.blocks {
            merged_blocks.insert((key.0, key.1, remap[key.2 as usize]), widen(cell, d.w()));
        }
    }
    for (key, cell) in cells {
        merged.entry(key).and_modify(|c| c.merge(&cell)).or_insert(cell);
    }
    for (key, cell) in blocks {
        merged_blocks.entry(key).and_modify(|c| c.merge(&cell)).or_insert(cell);
    }
    let mut watermark = old.schema.watermark.clone();
    for (k, v) in &gr.top_id {
        let e = watermark.entry(d.kinds[*k as usize].clone()).or_insert(0);
        *e = (*e).max(*v);
    }
    let stale_cells = old.schema.stale_cells.iter().map(|k| (k.0, k.1, k.2, remap[k.3 as usize])).collect();
    let stale_blocks = old.schema.stale_blocks.iter().map(|k| (k.0, k.1, remap[k.2 as usize])).collect();
    let schema = Schema {
        kinds: d.kinds.clone(),
        groups: d.groups.clone(),
        days,
        facets: d.facets.clone(),
        bits_field: d.bits_field.clone(),
        measures: d.measures(),
        id_field: d.id_field.clone(),
        group_field: d.group_field.clone(),
        records: old.schema.records + added,
        build_ms: started.elapsed().as_millis() as u64,
        watermark,
        ranges: d.ranges.clone(),
        extra: d.extra.clone(),
        stale_cells,
        stale_blocks,
        change_seq: old.schema.change_seq,
    };
    sorted_cube(schema, merged, merged_blocks)
}

fn sorted_cube(schema: Schema, cells: HashMap<Key, Cell>, blocks: HashMap<BlockKey, Cell>) -> Cube {
    let mut cells: Vec<(Key, Cell)> = cells.into_iter().collect();
    cells.sort_by_key(|(k, _)| pack(k.0, k.1 as u64, k.2, k.3));
    let mut blocks: Vec<(BlockKey, Cell)> = blocks.into_iter().collect();
    blocks.sort_by_key(|(k, _)| pack(k.0, k.1, 0, k.2));
    let mut cube = Cube { schema, cells, blocks, ..Default::default() };
    cube.index();
    cube
}

/// Changed rows applied to a cube (v4): the totals of their old versions
/// (`minus`: updated and deleted rows) taken out, of their new versions
/// (`plus`) added. `d` must be the cube's dimensions (values only appended).
pub(crate) fn apply_delta(old: Cube, d: &Dims, plus: &Grains, minus: &Grains, seq: u64, started: Instant) -> Cube {
    let mut days = old.schema.days.clone();
    let mut new_days: Vec<String> = plus
        .day_keys
        .iter()
        .map(|(_, s)| s.clone())
        .filter(|s| !s.is_empty() && !old.schema.days.contains(s))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    new_days.sort();
    days.extend(new_days);
    let remap = remap_conds(&old.schema.facets, &d.facets);
    let mut cells: HashMap<Key, Cell> = HashMap::new();
    let mut blocks: HashMap<BlockKey, Cell> = HashMap::new();
    type Entries = (Vec<(Key, Cell)>, Vec<(BlockKey, Cell)>);
    let (old_cells, old_blocks): Entries = match &old.mapped {
        Some(m) => (m.all_cells().collect(), m.all_blocks().collect()),
        None => (old.cells.clone(), old.blocks.clone()),
    };
    for (key, cell) in old_cells {
        cells.insert((key.0, key.1, key.2, remap[key.3 as usize]), widen(cell, d.w()));
    }
    for (key, cell) in old_blocks {
        blocks.insert((key.0, key.1, remap[key.2 as usize]), widen(cell, d.w()));
    }
    let mut stale_cells: HashSet<Key> =
        old.schema.stale_cells.iter().map(|k| (k.0, k.1, k.2, remap[k.3 as usize])).collect();
    let mut stale_blocks: HashSet<BlockKey> =
        old.schema.stale_blocks.iter().map(|k| (k.0, k.1, remap[k.2 as usize])).collect();
    let (mc, mb) = assemble(d, minus, &days);
    for (key, o) in mc {
        if let Some(c) = cells.get_mut(&key) {
            if c.subtract(&o) {
                stale_cells.insert(key);
            }
            if c.n == 0 {
                cells.remove(&key);
                stale_cells.remove(&key);
            }
        }
    }
    for (key, o) in mb {
        if let Some(c) = blocks.get_mut(&key) {
            if c.subtract(&o) {
                stale_blocks.insert(key);
            }
            if c.n == 0 {
                blocks.remove(&key);
                stale_blocks.remove(&key);
            }
        }
    }
    let (pc, pb) = assemble(d, plus, &days);
    for (key, cell) in pc {
        cells.entry(key).and_modify(|c| c.merge(&cell)).or_insert(cell);
    }
    for (key, cell) in pb {
        blocks.entry(key).and_modify(|c| c.merge(&cell)).or_insert(cell);
    }
    let mut stale_cells: Vec<Key> = stale_cells.into_iter().collect();
    stale_cells.sort_unstable();
    let mut stale_blocks: Vec<BlockKey> = stale_blocks.into_iter().collect();
    stale_blocks.sort_unstable();
    let schema = Schema {
        kinds: d.kinds.clone(),
        groups: d.groups.clone(),
        days,
        facets: d.facets.clone(),
        bits_field: d.bits_field.clone(),
        measures: d.measures(),
        id_field: d.id_field.clone(),
        group_field: d.group_field.clone(),
        records: (old.schema.records + plus.records).saturating_sub(minus.records),
        build_ms: started.elapsed().as_millis() as u64,
        watermark: old.schema.watermark.clone(),
        ranges: d.ranges.clone(),
        extra: d.extra.clone(),
        stale_cells,
        stale_blocks,
        change_seq: seq,
    };
    sorted_cube(schema, cells, blocks)
}

#[cfg(feature = "duckdb")]
pub use duck::{
    build as build_duckdb, build_conn, new_rows as new_rows_duckdb, new_rows_conn, update as update_duckdb, update_conn,
};

/// How often a watched cube takes in new rows.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Refresh {
    /// Every `every_ms` (0: as often as possible), apply whatever rows arrived.
    Interval { every_ms: u64 },
    /// Check every `check_every_ms`; apply once at least `min_new_rows` arrived.
    Rows { min_new_rows: u64, check_every_ms: u64 },
}

/// What `casper watch` reads at start.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct WatchConfig {
    pub state: String,
    pub db: String,
    pub tables: Vec<String>,
    pub group: String,
    pub date: String,
    pub id: String,
    pub filters: Vec<String>,
    pub measures: Vec<String>,
    #[serde(default)]
    pub derived: Vec<String>,
    #[serde(default)]
    pub joins: Vec<Join>,
    #[serde(default)]
    pub ranges: Vec<RangeSpec>,
    #[serde(default)]
    pub extra: Vec<String>,
    pub refresh: Refresh,
}

impl WatchConfig {
    pub fn spec(&self) -> SqlSpec {
        SqlSpec {
            tables: self.tables.clone(),
            group: self.group.clone(),
            date: self.date.clone(),
            id: self.id.clone(),
            filters: self.filters.clone(),
            measures: self.measures.clone(),
            derived: self.derived.clone(),
            joins: self.joins.clone(),
            ranges: self.ranges.clone(),
            extra: self.extra.clone(),
        }
    }
}

/// Old condition id -> new condition id, when value lists grew.
fn remap_conds(old: &[(String, Vec<String>)], new: &[(String, Vec<String>)]) -> Vec<u32> {
    let (oc, nc) = (Conds::new(old), Conds::new(new));
    let nf: HashMap<&str, usize> = new.iter().enumerate().map(|(i, (f, _))| (f.as_str(), i)).collect();
    let max = oc.single.values().chain(oc.pair.values()).copied().max().unwrap_or(0) as usize;
    let mut out = vec![0u32; max + 1];
    let to_new = |f: usize, v: usize| -> Option<(usize, usize)> {
        let (name, vals) = &old[f];
        let fi = *nf.get(name.as_str())?;
        let vi = new[fi].1.iter().position(|x| x == &vals[v])?;
        Some((fi, vi))
    };
    for ((f, v), id) in &oc.single {
        if let Some(fv) = to_new(*f, *v) {
            out[*id as usize] = nc.single[&fv];
        }
    }
    for ((f, v, g, w), id) in &oc.pair {
        if let (Some(a), Some(b)) = (to_new(*f, *v), to_new(*g, *w)) {
            let (a, b) = if a.0 < b.0 { (a, b) } else { (b, a) };
            out[*id as usize] = nc.pair[&(a.0, a.1, b.0, b.1)];
        }
    }
    out
}

fn widen(mut c: Cell, w: usize) -> Cell {
    c.bits.resize(w, 0);
    c
}

// ---- the binary file ------------------------------------------------------------------

/// Write `cube` as a v2 file (to a temporary name, then renamed).
pub fn write(cube: &Cube, path: &Path) -> Result<u64, String> {
    let m = cube.schema.measures.len();
    let w = cube.schema.bits_field.as_ref().map_or(0, |(_, v)| v.len().div_ceil(64));
    let schema = serde_json::to_vec(&cube.schema).map_err(err)?;
    let tmp = path.with_extension("bin.tmp");
    let mut f = std::io::BufWriter::with_capacity(1 << 22, std::fs::File::create(&tmp).map_err(err)?);
    let mut put = |b: &[u8]| f.write_all(b).map_err(err);
    put(MAGIC)?;
    put(&2u32.to_le_bytes())?;
    put(&(m as u32).to_le_bytes())?;
    put(&(w as u32).to_le_bytes())?;
    put(&0u32.to_le_bytes())?;
    put(&(schema.len() as u64).to_le_bytes())?;
    put(&schema)?;
    put(&vec![0u8; (8 - schema.len() % 8) % 8])?;
    put(&(cube.cells.len() as u64).to_le_bytes())?;
    put(&(cube.blocks.len() as u64).to_le_bytes())?;
    for (k, _) in &cube.cells {
        put(&pack(k.0, k.1 as u64, k.2, k.3).to_le_bytes())?;
    }
    for (k, _) in &cube.blocks {
        put(&pack(k.0, k.1, 0, k.2).to_le_bytes())?;
    }
    let mut rec = Vec::with_capacity(8 + 32 * m + 8 * w);
    for c in cube.cells.iter().map(|(_, c)| c).chain(cube.blocks.iter().map(|(_, c)| c)) {
        rec.clear();
        rec.extend_from_slice(&c.n.to_le_bytes());
        for t in 0..m {
            rec.extend_from_slice(&c.sum.get(t).copied().unwrap_or(0.0).to_le_bytes());
        }
        for t in 0..m {
            rec.extend_from_slice(&c.min.get(t).copied().unwrap_or(f64::INFINITY).to_le_bytes());
        }
        for t in 0..m {
            rec.extend_from_slice(&c.max.get(t).copied().unwrap_or(f64::NEG_INFINITY).to_le_bytes());
        }
        for t in 0..m {
            rec.extend_from_slice(&c.has.get(t).copied().unwrap_or(0).to_le_bytes());
        }
        for t in 0..w {
            rec.extend_from_slice(&c.bits.get(t).copied().unwrap_or(0).to_le_bytes());
        }
        put(&rec)?;
    }
    f.flush().map_err(err)?;
    drop(f);
    std::fs::rename(&tmp, path).map_err(err)?;
    Ok(std::fs::metadata(path).map_err(err)?.len())
}

/// A v2 file, memory-mapped: cells are read where they lie.
#[derive(Debug)]
pub struct Mapped {
    map: Mmap,
    m: usize,
    w: usize,
    rec: usize,
    n_cells: usize,
    n_blocks: usize,
    keys: usize,
    recs: usize,
}

pub fn is_v2(path: &Path) -> bool {
    let mut head = [0u8; 8];
    std::fs::File::open(path).and_then(|mut f| std::io::Read::read_exact(&mut f, &mut head)).is_ok() && &head == MAGIC
}

pub fn load(path: &Path) -> Result<Cube, String> {
    let file = std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    // SAFETY: the file is not modified while mapped (updates write a new file and rename it).
    let map = unsafe { Mmap::map(&file) }.map_err(err)?;
    let u32_at = |o: usize| u32::from_le_bytes(map[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(map[o..o + 8].try_into().unwrap());
    if &map[..8] != MAGIC {
        return Err("not a v2 cube".into());
    }
    let (m, w) = (u32_at(12) as usize, u32_at(16) as usize);
    let slen = u64_at(24) as usize;
    let schema: Schema = serde_json::from_slice(&map[32..32 + slen]).map_err(err)?;
    let mut o = 32 + slen;
    o += (8 - o % 8) % 8;
    let n_cells = u64_at(o) as usize;
    let n_blocks = u64_at(o + 8) as usize;
    let keys = o + 16;
    let recs = keys + 16 * (n_cells + n_blocks);
    let rec = 8 + 32 * m + 8 * w;
    let mut cube =
        Cube { schema, mapped: Some(Mapped { map, m, w, rec, n_cells, n_blocks, keys, recs }), ..Default::default() };
    cube.index();
    Ok(cube)
}

impl Mapped {
    pub fn len(&self) -> usize {
        self.n_cells + self.n_blocks
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn key(&self, i: usize) -> u128 {
        let o = self.keys + 16 * i;
        u128::from_le_bytes(self.map[o..o + 16].try_into().unwrap())
    }

    fn find(&self, from: usize, to: usize, key: u128) -> Option<usize> {
        let (mut lo, mut hi) = (from, to);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.key(mid).cmp(&key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn record(&self, i: usize) -> Cell {
        let o = self.recs + self.rec * i;
        let f = |j: usize| f64::from_le_bytes(self.map[o + 8 * j..o + 8 * j + 8].try_into().unwrap());
        let u = |j: usize| u64::from_le_bytes(self.map[o + 8 * j..o + 8 * j + 8].try_into().unwrap());
        let m = self.m;
        Cell {
            n: u(0),
            sum: (0..m).map(|t| f(1 + t)).collect(),
            min: (0..m).map(|t| f(1 + m + t)).collect(),
            max: (0..m).map(|t| f(1 + 2 * m + t)).collect(),
            has: (0..m).map(|t| u(1 + 3 * m + t)).collect(),
            bits: (0..self.w).map(|t| u(1 + 4 * m + t)).collect(),
        }
    }

    pub(crate) fn cell(&self, k: Key) -> Option<Cell> {
        self.find(0, self.n_cells, pack(k.0, k.1 as u64, k.2, k.3)).map(|i| self.record(i))
    }

    pub(crate) fn block(&self, k: BlockKey) -> Option<Cell> {
        self.find(self.n_cells, self.n_cells + self.n_blocks, pack(k.0, k.1, 0, k.2)).map(|i| self.record(i))
    }

    fn unpack(&self, i: usize) -> (u8, u64, u32, u32) {
        let k = self.key(i);
        (
            (k >> 120) as u8,
            ((k >> 64) & 0xFF_FFFF_FFFF_FFFF) as u64,
            ((k >> 32) & 0xFFFF_FFFF) as u32,
            (k & 0xFFFF_FFFF) as u32,
        )
    }

    pub(crate) fn all_cells(&self) -> impl Iterator<Item = (Key, Cell)> + '_ {
        (0..self.n_cells).map(|i| {
            let (k, t, g, c) = self.unpack(i);
            ((k, t as u32, g, c), self.record(i))
        })
    }

    pub(crate) fn all_blocks(&self) -> impl Iterator<Item = (BlockKey, Cell)> + '_ {
        (self.n_cells..self.n_cells + self.n_blocks).map(|i| {
            let (k, t, _, c) = self.unpack(i);
            ((k, t, c), self.record(i))
        })
    }
}
