//! The cube (C7): composable facts that answer structured aggregate
//! requests (the same shape as Leviathan's `aggregate`) without a scan.
//!
//! Built in one pass over a Leviathan index. Every cell keeps a record count
//! and, for each numeric measure, the sum, min and max (so counts, totals,
//! averages, extremes and ratios of totals combine across cells), plus a
//! bitset of a mid-cardinality field's values (so "how many different"
//! combines too). Cells:
//!
//! - per kind, day and group;
//! - per kind and day, and per kind and group, and per kind overall, each
//!   with no condition, one filter value, or two filter values of different
//!   fields (low-cardinality fields only);
//! - per kind and block of `BLOCK` consecutive numeric ids (running totals
//!   for id ranges), with no condition or one filter value.
//!
//! Derived measures (`a/b`, a per-record ratio skipping zero denominators)
//! are added when asked for: Casper learns which from the requests it could
//! not answer. A request is answered only when cells determine it exactly;
//! otherwise the answer says why not, and the caller asks Leviathan.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Instant;

use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Rows per id block.
pub const BLOCK: u64 = 10_000;
/// Range buckets share the block keys: `RANGE_BASE | range << 32 | bucket`.
pub const RANGE_BASE: u64 = 1 << 52;

/// Running totals of one numeric field in fixed-width buckets: bucket 0 holds
/// values below `origin`, bucket `buckets + 1` values from the top edge up.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RangeSpec {
    pub field: String,
    pub origin: f64,
    pub width: f64,
    pub buckets: u32,
}
/// Filter fields with at most this many values are cube dimensions.
const LOW: i64 = 12;
/// A field with at most this many values gets distinct-value bitsets.
const BITS: i64 = 1_024;

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Cell {
    pub n: u64,
    pub sum: Vec<f64>,
    /// JSON has no infinity: a measure with no values is saved as null.
    #[serde(serialize_with = "finite::save", deserialize_with = "finite::min")]
    pub min: Vec<f64>,
    #[serde(serialize_with = "finite::save", deserialize_with = "finite::max")]
    pub max: Vec<f64>,
    /// Records with a value, per measure (averages divide by this).
    pub has: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bits: Vec<u64>,
}

impl Cell {
    pub(crate) fn new(measures: usize, bits: usize) -> Cell {
        Cell {
            n: 0,
            sum: vec![0.0; measures],
            min: vec![f64::INFINITY; measures],
            max: vec![f64::NEG_INFINITY; measures],
            has: vec![0; measures],
            bits: vec![0; bits],
        }
    }

    fn add(&mut self, values: &[Option<f64>], bit: Option<usize>) {
        self.n += 1;
        for (i, v) in values.iter().enumerate() {
            if let Some(x) = v {
                self.sum[i] += x;
                self.has[i] += 1;
                if *x < self.min[i] {
                    self.min[i] = *x;
                }
                if *x > self.max[i] {
                    self.max[i] = *x;
                }
            }
        }
        if let Some(b) = bit
            && !self.bits.is_empty()
        {
            self.bits[b / 64] |= 1 << (b % 64);
        }
    }

    pub(crate) fn merge(&mut self, o: &Cell) {
        if o.sum.is_empty() && o.n == 0 {
            return;
        }
        if self.sum.is_empty() && (self.n == 0 || !o.sum.is_empty()) {
            *self = o.clone();
            return;
        }
        self.n += o.n;
        for i in 0..self.sum.len() {
            self.sum[i] += o.sum[i];
            self.has[i] += o.has[i];
            self.min[i] = lowest(self.min[i], o.min[i]);
            self.max[i] = highest(self.max[i], o.max[i]);
        }
        if self.bits.len() == o.bits.len() {
            for (a, b) in self.bits.iter_mut().zip(&o.bits) {
                *a |= b;
            }
        } else {
            self.bits.clear();
        }
    }

    /// Take out rows added earlier (`o`: their totals). Counts and sums
    /// reverse exactly; a min or max the removed rows may have held becomes
    /// NaN (unknown until rebuilt), and removed distinct values make the
    /// bitset unknown (returns true).
    // `!(a > b)` is deliberate: it is also true when either side is NaN.
    #[allow(clippy::neg_cmp_op_on_partial_ord)]
    pub(crate) fn subtract(&mut self, o: &Cell) -> bool {
        if o.n == 0 || self.n == 0 {
            return false;
        }
        self.n = self.n.saturating_sub(o.n);
        for i in 0..self.sum.len().min(o.sum.len()) {
            if o.has[i] == 0 {
                continue;
            }
            self.sum[i] -= o.sum[i];
            self.has[i] = self.has[i].saturating_sub(o.has[i]);
            if self.has[i] == 0 {
                self.sum[i] = 0.0;
                self.min[i] = f64::INFINITY;
                self.max[i] = f64::NEG_INFINITY;
                continue;
            }
            if !(o.min[i] > self.min[i]) {
                self.min[i] = f64::NAN;
            }
            if !(o.max[i] < self.max[i]) {
                self.max[i] = f64::NAN;
            }
        }
        o.bits.iter().any(|b| *b != 0)
    }
}

/// Min and max that keep NaN (a value unknown since rows were removed).
pub(crate) fn lowest(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() { f64::NAN } else { a.min(b) }
}

pub(crate) fn highest(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() { f64::NAN } else { a.max(b) }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Schema {
    pub kinds: Vec<String>,
    pub groups: Vec<String>,
    pub days: Vec<String>,
    /// Low-cardinality filter fields and their values.
    pub facets: Vec<(String, Vec<String>)>,
    /// The field with distinct-value bitsets, and its values.
    pub bits_field: Option<(String, Vec<String>)>,
    /// Measures: numeric fields, then derived `a/b`.
    pub measures: Vec<String>,
    /// The numeric id field per kind (id ranges), if ids are numeric.
    pub id_field: Option<String>,
    pub group_field: Option<String>,
    pub records: u64,
    pub build_ms: u64,
    /// Highest id applied per kind (v2: incremental updates add rows above it).
    #[serde(default)]
    pub watermark: BTreeMap<String, u64>,
    /// Numeric fields with range buckets (v3).
    #[serde(default)]
    pub ranges: Vec<RangeSpec>,
    /// Filter fields that also have day × group cells (v3, learned).
    #[serde(default)]
    pub extra: Vec<String>,
    /// Cells and blocks whose distinct-value bitsets are unknown since rows
    /// were removed (v4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_cells: Vec<Key>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_blocks: Vec<BlockKey>,
    /// The last change-log entry applied (v4, databases with `casper track`).
    #[serde(default)]
    pub change_seq: u64,
}

/// A cell's address. `time`: 0 = all time, d + 1 = day d. `group`: 0 = all,
/// g + 1 = group g. `cond`: 0 = none, then single values, then pairs.
pub(crate) type Key = (u8, u32, u32, u32);
/// (kind, block, cond)
pub(crate) type BlockKey = (u8, u64, u32);

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Cube {
    pub schema: Schema,
    pub(crate) cells: Vec<(Key, Cell)>,
    pub(crate) blocks: Vec<(BlockKey, Cell)>,
    /// v2: cells read from a memory-mapped binary file instead.
    #[serde(skip)]
    pub(crate) mapped: Option<crate::cube2::Mapped>,
    #[serde(skip)]
    pub(crate) cell_map: HashMap<Key, usize>,
    #[serde(skip)]
    pub(crate) block_map: HashMap<BlockKey, usize>,
    #[serde(skip)]
    pub(crate) conds: Conds,
    #[serde(skip)]
    pub(crate) stale_cells: std::collections::HashSet<Key>,
    #[serde(skip)]
    pub(crate) stale_blocks: std::collections::HashSet<BlockKey>,
}

/// Condition ids: single values and pairs of values of different fields.
#[derive(Debug, Default, Clone)]
pub(crate) struct Conds {
    pub(crate) single: HashMap<(usize, usize), u32>,
    pub(crate) pair: HashMap<(usize, usize, usize, usize), u32>,
}

impl Conds {
    pub(crate) fn new(facets: &[(String, Vec<String>)]) -> Conds {
        let mut c = Conds::default();
        let mut next = 1;
        for (f, (_, vs)) in facets.iter().enumerate() {
            for v in 0..vs.len() {
                c.single.insert((f, v), next);
                next += 1;
            }
        }
        for f in 0..facets.len() {
            for g in f + 1..facets.len() {
                for v in 0..facets[f].1.len() {
                    for w in 0..facets[g].1.len() {
                        c.pair.insert((f, v, g, w), next);
                        next += 1;
                    }
                }
            }
        }
        c
    }
}

impl Cube {
    pub(crate) fn index(&mut self) {
        self.cell_map = self.cells.iter().enumerate().map(|(i, (k, _))| (*k, i)).collect();
        self.block_map = self.blocks.iter().enumerate().map(|(i, (k, _))| (*k, i)).collect();
        self.conds = Conds::new(&self.schema.facets);
        self.stale_cells = self.schema.stale_cells.iter().copied().collect();
        self.stale_blocks = self.schema.stale_blocks.iter().copied().collect();
    }

    pub fn load(path: &Path) -> Result<Cube, String> {
        if crate::cube2::is_v2(path) {
            return crate::cube2::load(path);
        }
        let text = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
        let mut c: Cube = serde_json::from_slice(&text).map_err(err)?;
        c.index();
        Ok(c)
    }

    pub fn save(&self, path: &Path) -> Result<u64, String> {
        let bytes = serde_json::to_vec(self).map_err(err)?;
        std::fs::write(path, &bytes).map_err(err)?;
        Ok(bytes.len() as u64)
    }

    /// Build from a Leviathan index; `derived` are `a/b` measures to add.
    pub fn build(index: &Path, derived: &[String]) -> Result<Cube, String> {
        let conn =
            Connection::open_with_flags(index, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
                .map_err(err)?;
        let meta = |key: &str| -> Option<String> {
            conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)).ok()
        };
        let config: Value = meta("config").and_then(|c| serde_json::from_str(&c).ok()).unwrap_or(Value::Null);
        let field_of = |name: &str| -> Option<String> {
            config["fields"][name].as_str().map(String::from).or_else(|| {
                config["kinds"].as_array()?.iter().find_map(|k| k["fields"][name].as_str().map(String::from))
            })
        };
        let group_field = field_of("group");
        let id_field = field_of("id");
        let mut by_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut stmt = conn.prepare("SELECT field, value FROM facets ORDER BY field, value").map_err(err)?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).map_err(err)? {
            let (f, v) = row.map_err(err)?;
            by_field.entry(f).or_default().push(v);
        }
        drop(stmt);
        let skip: Vec<String> = by_field.keys().cloned().chain(group_field.clone()).chain(id_field.clone()).collect();
        let measures: Vec<String> =
            crate::digest::numeric_fields_of(&conn)?.into_iter().filter(|f| !skip.contains(f)).collect();
        Self::build_rows(
            &conn,
            "SELECT grp, date, facets, doc FROM records",
            by_field,
            measures,
            group_field,
            id_field,
            derived,
        )
    }

    /// Build from plain SQL tables with the same data (one kind per table),
    /// for when Leviathan's index is not available: every row as
    /// `(group, date, filter values, numbers)`, the same shape Leviathan stores.
    #[allow(clippy::too_many_arguments)]
    pub fn build_sql(
        db: &Path,
        tables: &[String],
        group: &str,
        date: &str,
        id: &str,
        filters: &[String],
        measures: &[String],
        derived: &[String],
    ) -> Result<Cube, String> {
        let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .map_err(err)?;
        let mut by_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
        by_field.insert("_kind".into(), tables.to_vec());
        for f in filters {
            let union = tables
                .iter()
                .map(|t| format!("SELECT DISTINCT CAST({f} AS TEXT) AS v FROM {t}"))
                .collect::<Vec<_>>()
                .join(" UNION ");
            let mut stmt = conn.prepare(&format!("SELECT v FROM ({union}) ORDER BY v")).map_err(err)?;
            let vals: Vec<String> =
                stmt.query_map([], |r| r.get(0)).map_err(err)?.collect::<Result<_, _>>().map_err(err)?;
            by_field.insert(f.clone(), vals);
        }
        let facets_json = |t: &str| -> String {
            let parts: Vec<String> = std::iter::once(format!("json_array('_kind', '{t}')"))
                .chain(filters.iter().map(|f| format!("json_array('{f}', CAST({f} AS TEXT))")))
                .collect();
            format!("json_array({})", parts.join(", "))
        };
        let doc_json = std::iter::once(id.to_string())
            .chain(measures.iter().cloned())
            .map(|f| format!("'{f}', {f}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = tables
            .iter()
            .map(|t| {
                format!(
                    "SELECT CAST({group} AS TEXT), replace({date}, ' ', 'T'), {}, json_object({doc_json}) FROM {t}",
                    facets_json(t)
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        Self::build_rows(
            &conn,
            &sql,
            by_field,
            measures.to_vec(),
            Some(group.to_string()),
            Some(id.to_string()),
            derived,
        )
    }

    fn build_rows(
        conn: &Connection,
        rows_sql: &str,
        mut by_field: BTreeMap<String, Vec<String>>,
        mut measures: Vec<String>,
        group_field: Option<String>,
        id_field: Option<String>,
        derived: &[String],
    ) -> Result<Cube, String> {
        let started = Instant::now();
        // Filter fields: low-cardinality ones are dimensions, one mid one gets bitsets.
        let kinds = by_field.remove("_kind").unwrap_or_default();
        let facets: Vec<(String, Vec<String>)> =
            by_field.iter().filter(|(_, v)| v.len() as i64 <= LOW).map(|(f, v)| (f.clone(), v.clone())).collect();
        let bits_field = by_field
            .iter()
            .filter(|(_, v)| v.len() as i64 > LOW && v.len() as i64 <= BITS)
            .max_by_key(|(_, v)| v.len())
            .map(|(f, v)| (f.clone(), v.clone()));
        let derived: Vec<(usize, usize, String)> = derived
            .iter()
            .filter_map(|d| {
                let (a, b) = d.split_once('/')?;
                let ai = measures.iter().position(|m| m == a.trim())?;
                let bi = measures.iter().position(|m| m == b.trim())?;
                Some((ai, bi, d.clone()))
            })
            .collect();
        let base = measures.len();
        measures.extend(derived.iter().map(|(_, _, d)| d.clone()));
        let nm = measures.len();
        let nbits = bits_field.as_ref().map_or(0, |(_, v)| v.len().div_ceil(64));
        let conds = Conds::new(&facets);

        let kind_ix: HashMap<String, u8> = kinds.iter().enumerate().map(|(i, k)| (k.clone(), i as u8)).collect();
        let facet_ix: HashMap<&str, (usize, HashMap<&str, usize>)> = facets
            .iter()
            .enumerate()
            .map(|(i, (f, vs))| (f.as_str(), (i, vs.iter().enumerate().map(|(j, v)| (v.as_str(), j)).collect())))
            .collect();
        let bit_ix: HashMap<&str, usize> = bits_field
            .as_ref()
            .map(|(_, vs)| vs.iter().enumerate().map(|(i, v)| (v.as_str(), i)).collect())
            .unwrap_or_default();
        let bits_name = bits_field.as_ref().map(|(f, _)| f.clone());

        let mut groups: Vec<String> = Vec::new();
        let mut group_ix: HashMap<String, u32> = HashMap::new();
        let mut days: Vec<String> = Vec::new();
        let mut day_ix: HashMap<String, u32> = HashMap::new();
        let mut cells: HashMap<Key, Cell> = HashMap::new();
        let mut blocks: HashMap<BlockKey, Cell> = HashMap::new();
        let mut records = 0u64;

        let mut stmt = conn.prepare(rows_sql).map_err(err)?;
        let mut rows = stmt.query([]).map_err(err)?;
        let mut values: Vec<Option<f64>> = vec![None; nm];
        while let Some(row) = rows.next().map_err(err)? {
            records += 1;
            let grp: Option<String> = row.get(0).map_err(err)?;
            let date: Option<String> = row.get(1).map_err(err)?;
            let fj: Option<String> = row.get(2).map_err(err)?;
            let fv: Vec<(String, String)> =
                fj.as_deref().and_then(|f| serde_json::from_str(f).ok()).unwrap_or_default();
            let Some(k) = fv.iter().find(|(f, _)| f == "_kind").and_then(|(_, v)| kind_ix.get(v)).copied() else {
                continue;
            };
            let mut set: Vec<(usize, usize)> = Vec::new();
            let mut bit = None;
            for (f, v) in &fv {
                if let Some((fi, vals)) = facet_ix.get(f.as_str())
                    && let Some(vi) = vals.get(v.as_str())
                {
                    set.push((*fi, *vi));
                }
                if bits_name.as_deref() == Some(f.as_str()) {
                    bit = bit_ix.get(v.as_str()).copied();
                }
            }
            set.sort();
            let doc: String = row.get(3).map_err(err)?;
            let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&doc) else { continue };
            for (i, m) in measures[..base].iter().enumerate() {
                values[i] = map.get(m).and_then(number);
            }
            for (j, (a, b, _)) in derived.iter().enumerate() {
                values[base + j] = match (values[*a], values[*b]) {
                    (Some(x), Some(y)) if y != 0.0 => Some(x / y),
                    _ => None,
                };
            }
            let t = date.as_deref().filter(|d| d.len() >= 10).map(|d| {
                let d = &d[..10];
                match day_ix.get(d) {
                    Some(i) => *i + 1,
                    None => {
                        days.push(d.to_string());
                        day_ix.insert(d.to_string(), days.len() as u32 - 1);
                        days.len() as u32
                    }
                }
            });
            let g = grp.map(|g| match group_ix.get(&g) {
                Some(i) => *i + 1,
                None => {
                    groups.push(g.clone());
                    group_ix.insert(g, groups.len() as u32 - 1);
                    groups.len() as u32
                }
            });
            let mut cids: Vec<u32> = vec![0];
            for &(f, v) in &set {
                cids.push(conds.single[&(f, v)]);
            }
            for i in 0..set.len() {
                for j in i + 1..set.len() {
                    let (a, b) = (set[i], set[j]);
                    cids.push(conds.pair[&(a.0, a.1, b.0, b.1)]);
                }
            }
            let mut add = |key: Key, bits: bool| {
                cells.entry(key).or_insert_with(|| Cell::new(nm, if bits { nbits } else { 0 })).add(&values, bit);
            };
            if let (Some(t), Some(g)) = (t, g) {
                add((k, t, g, 0), true);
            }
            // Bitsets on no-condition and one-value cells (not on pairs).
            for (i, &c) in cids.iter().enumerate() {
                let bits = i <= set.len();
                if let Some(t) = t {
                    add((k, t, 0, c), bits);
                }
                if let Some(g) = g {
                    add((k, 0, g, c), bits);
                }
                add((k, 0, 0, c), bits);
            }
            if let Some(id) = id_field.as_ref().and_then(|f| map.get(f)).and_then(number).filter(|x| *x >= 1.0) {
                let b = (id as u64 - 1) / BLOCK;
                for &c in cids.iter().take(1 + set.len()) {
                    blocks
                        .entry((k, b, c))
                        .or_insert_with(|| Cell::new(nm, if c == 0 { nbits } else { 0 }))
                        .add(&values, bit);
                }
            }
        }
        let mut cube = Cube {
            schema: Schema {
                kinds,
                groups,
                days,
                facets,
                bits_field,
                measures,
                id_field,
                group_field,
                records,
                build_ms: started.elapsed().as_millis() as u64,
                watermark: BTreeMap::new(),
                ranges: Vec::new(),
                extra: Vec::new(),
                ..Default::default()
            },
            cells: cells.into_iter().collect(),
            blocks: blocks.into_iter().collect(),
            ..Default::default()
        };
        cube.index();
        Ok(cube)
    }

    pub fn cells(&self) -> usize {
        match &self.mapped {
            Some(m) => m.len(),
            None => self.cells.len() + self.blocks.len(),
        }
    }

    // ---- answering ------------------------------------------------------------

    fn cell(&self, k: Key) -> Option<Cow<'_, Cell>> {
        let c = match &self.mapped {
            Some(m) => m.cell(k).map(Cow::Owned),
            None => self.cell_map.get(&k).map(|i| Cow::Borrowed(&self.cells[*i].1)),
        };
        // An empty bitset makes merged distinct counts unavailable.
        if self.stale_cells.contains(&k) {
            c.map(|c| Cow::Owned(Cell { bits: Vec::new(), ..c.into_owned() }))
        } else {
            c
        }
    }

    fn block(&self, k: BlockKey) -> Option<Cow<'_, Cell>> {
        let c = match &self.mapped {
            Some(m) => m.block(k).map(Cow::Owned),
            None => self.block_map.get(&k).map(|i| Cow::Borrowed(&self.blocks[*i].1)),
        };
        if self.stale_blocks.contains(&k) {
            c.map(|c| Cow::Owned(Cell { bits: Vec::new(), ..c.into_owned() }))
        } else {
            c
        }
    }

    /// Answer a structured request, or say why the cube cannot.
    pub fn answer(&self, q: &Value) -> Value {
        match self.try_answer(q) {
            Ok(v) => v,
            Err(reason) => json!({"covered": false, "reason": reason}),
        }
    }

    fn try_answer(&self, q: &Value) -> Result<Value, String> {
        let s = &self.schema;
        let kind = q["kind"].as_str().ok_or("a kind (table) is required")?;
        let k = s.kinds.iter().position(|x| x == kind).ok_or(format!("unknown kind {kind}"))? as u8;
        if let Some(v) = self.try_range(q, k)? {
            return Ok(v);
        }
        let conds = self.conditions(q)?;
        let metric = q["metric"].as_str().unwrap_or("count");
        let field = q["field"].as_str();

        // Which groups.
        let group_filter: Option<Vec<u32>> = if let Some(g) = q["group"].as_str() {
            Some(vec![s.groups.iter().position(|x| x == g).ok_or(format!("unknown group {g}"))? as u32 + 1])
        } else if let Some([lo, hi]) = q["groups_between"].as_array().map(|a| a.as_slice()) {
            let (lo, hi) = (lo.as_f64().unwrap_or(f64::MIN), hi.as_f64().unwrap_or(f64::MAX));
            Some(
                s.groups
                    .iter()
                    .enumerate()
                    .filter(|(_, g)| g.parse::<f64>().is_ok_and(|x| x >= lo && x <= hi))
                    .map(|(i, _)| i as u32 + 1)
                    .collect(),
            )
        } else {
            None
        };
        // Which days.
        let days: Option<Vec<u32>> = match (q["since"].as_str(), q["until"].as_str()) {
            (None, None) => None,
            (a, b) => {
                let (a, b) = (a.unwrap_or("0000"), b.unwrap_or("9999"));
                Some(
                    s.days
                        .iter()
                        .enumerate()
                        .filter(|(_, d)| d.as_str() >= a && &d[..b.len().min(10)] <= b)
                        .map(|(i, _)| i as u32 + 1)
                        .collect(),
                )
            }
        };
        let id_range = q["id_range"].as_array().map(|a| (a[0].as_u64().unwrap_or(0), a[1].as_u64().unwrap_or(0)));

        let by = q["by"].as_str();
        if let Some(by) = by {
            let limit = q["limit"].as_u64().unwrap_or(8) as usize;
            let mut rows: Vec<(String, Cell)> = Vec::new();
            if by == "group" || Some(by) == s.group_field.as_deref() {
                let candidates: Vec<u32> = match &group_filter {
                    Some(g) => g.clone(),
                    None => (1..=s.groups.len() as u32).collect(),
                };
                for g in candidates {
                    let c = self.select(k, Some(&[g]), days.as_deref(), id_range, &conds)?;
                    if c.n > 0 {
                        rows.push((s.groups[g as usize - 1].clone(), c));
                    }
                }
            } else if let Some((fi, (_, vals))) = s.facets.iter().enumerate().find(|(_, (f, _))| f == by) {
                for (vi, v) in vals.iter().enumerate() {
                    let mut c2 = conds.clone();
                    if let Some(allowed) = c2.get(&fi)
                        && !allowed.contains(&vi)
                    {
                        continue;
                    }
                    c2.insert(fi, vec![vi]);
                    let c = self.select(k, group_filter.as_deref(), days.as_deref(), id_range, &c2)?;
                    if c.n > 0 {
                        rows.push((v.clone(), c));
                    }
                }
            } else {
                return Err(format!("cannot break down by {by}"));
            }
            rows.sort_by(|a, b| b.1.n.cmp(&a.1.n).then_with(|| a.0.cmp(&b.0)));
            rows.truncate(limit);
            let out: Result<Vec<Value>, String> = rows
                .iter()
                .map(|(key, c)| Ok(json!({"key": key, "count": c.n, "value": self.metric(c, metric, field, q)?})))
                .collect();
            return Ok(json!({"covered": true, "rows": out?}));
        }
        let c = self.select(k, group_filter.as_deref(), days.as_deref(), id_range, &conds)?;
        Ok(json!({"covered": true, "value": self.metric(&c, metric, field, q)?, "count": c.n}))
    }

    /// Filter conditions as field index -> allowed value indices.
    fn conditions(&self, q: &Value) -> Result<BTreeMap<usize, Vec<usize>>, String> {
        let s = &self.schema;
        let mut out: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        let mut restrict = |fi: usize, allowed: Vec<usize>| {
            let e = out.entry(fi).or_insert_with(|| allowed.clone());
            e.retain(|v| allowed.contains(v));
        };
        if let Some(w) = q["where"].as_object() {
            for (f, v) in w {
                let (fi, (_, vals)) = s
                    .facets
                    .iter()
                    .enumerate()
                    .find(|(_, (name, _))| name == f)
                    .ok_or(format!("{f} is not a cube dimension"))?;
                let wanted: Vec<String> = match v {
                    Value::Array(a) => {
                        a.iter().map(|x| x.as_str().map(String::from).unwrap_or(x.to_string())).collect()
                    }
                    Value::String(x) => vec![x.clone()],
                    other => vec![other.to_string()],
                };
                restrict(fi, vals.iter().enumerate().filter(|(_, x)| wanted.contains(x)).map(|(i, _)| i).collect());
            }
        }
        for cmp in q["numeric"].as_array().into_iter().flatten().filter_map(Value::as_str) {
            let (f, op, x) = parse_cmp(cmp).ok_or(format!("cannot read condition {cmp}"))?;
            if Some(f.as_str()) == s.id_field.as_deref() {
                continue; // id ranges come as id_range
            }
            let (fi, (_, vals)) = s
                .facets
                .iter()
                .enumerate()
                .find(|(_, (name, _))| *name == f)
                .ok_or(format!("{f} comparisons need a scan"))?;
            restrict(
                fi,
                vals.iter()
                    .enumerate()
                    .filter(|(_, v)| v.parse::<f64>().is_ok_and(|y| op_holds(y, &op, x)))
                    .map(|(i, _)| i)
                    .collect(),
            );
        }
        if out.len() > 2 {
            return Err("more than two filter fields at once".into());
        }
        Ok(out)
    }

    /// The merged cell for a selection.
    fn select(
        &self,
        k: u8,
        groups: Option<&[u32]>,
        days: Option<&[u32]>,
        id_range: Option<(u64, u64)>,
        conds: &BTreeMap<usize, Vec<usize>>,
    ) -> Result<Cell, String> {
        // Condition ids: every combination of allowed values (alternatives add up).
        let fields: Vec<(&usize, &Vec<usize>)> = conds.iter().collect();
        let cids: Vec<u32> = match fields.as_slice() {
            [] => vec![0],
            [(f, vs)] => vs.iter().map(|v| self.conds.single[&(**f, *v)]).collect(),
            [(f, vs), (g, ws)] => {
                let mut out = Vec::new();
                for v in vs.iter() {
                    for w in ws.iter() {
                        out.push(self.conds.pair[&(**f, *v, **g, *w)]);
                    }
                }
                out
            }
            _ => return Err("more than two filter fields at once".into()),
        };
        let mut acc = Cell::default();
        if let Some((a, b)) = id_range {
            if days.is_some() || groups.is_some() {
                return Err("an id range with other scopes needs a scan".into());
            }
            if (a - 1) % BLOCK != 0 || b % BLOCK != 0 || b < a {
                return Err(format!("id range {a}..{b} is not on {BLOCK}-id block boundaries"));
            }
            if fields.len() > 1 {
                return Err("id ranges take at most one filter field".into());
            }
            for blk in (a - 1) / BLOCK..b / BLOCK {
                for &c in &cids {
                    if let Some(b) = self.block((k, blk, c)) {
                        acc.merge(&b);
                    }
                }
            }
            return Ok(acc);
        }
        match (groups, days) {
            (Some(gs), Some(ds)) => {
                // Day x group cells exist with no filter, or with one filter
                // field learned to be worth it (`extra`).
                if !conds.is_empty() {
                    let learned =
                        fields.len() == 1 && self.schema.extra.iter().any(|f| *f == self.schema.facets[*fields[0].0].0);
                    if !learned {
                        return Err("a group, a date range and a filter together need a scan".into());
                    }
                }
                for &g in gs {
                    for &d in ds {
                        for &c in &cids {
                            if let Some(x) = self.cell((k, d, g, c)) {
                                acc.merge(&x);
                            }
                        }
                    }
                }
            }
            (None, Some(ds)) => {
                for &d in ds {
                    for &c in &cids {
                        if let Some(x) = self.cell((k, d, 0, c)) {
                            acc.merge(&x);
                        }
                    }
                }
            }
            (Some(gs), None) => {
                for &g in gs {
                    for &c in &cids {
                        if let Some(x) = self.cell((k, 0, g, c)) {
                            acc.merge(&x);
                        }
                    }
                }
            }
            (None, None) => {
                for &c in &cids {
                    if let Some(x) = self.cell((k, 0, 0, c)) {
                        acc.merge(&x);
                    }
                }
            }
        }
        Ok(acc)
    }

    fn metric(&self, c: &Cell, metric: &str, field: Option<&str>, q: &Value) -> Result<Value, String> {
        let s = &self.schema;
        let mi = |f: &str| -> Result<usize, String> {
            s.measures.iter().position(|m| m == f).ok_or(format!("measure {f} is not in the cube"))
        };
        Ok(match metric {
            "count" => json!(c.n),
            "distinct" => {
                let f = field.ok_or("distinct needs a field")?;
                if s.bits_field.as_ref().map(|(b, _)| b.as_str()) != Some(f) || c.bits.is_empty() {
                    return Err(format!("distinct {f} is not in the cube for this scope"));
                }
                json!(c.bits.iter().map(|b| b.count_ones()).sum::<u32>())
            }
            "sum" | "avg" | "min" | "max" => {
                let f = field.ok_or("a field is required")?;
                let i = mi(f)?;
                if c.has.is_empty() || c.has[i] == 0 {
                    Value::Null
                } else if (metric == "min" && c.min[i].is_nan()) || (metric == "max" && c.max[i].is_nan()) {
                    return Err(format!("the {metric} of {f} changed with removed rows: needs a scan"));
                } else {
                    json!(match metric {
                        "sum" => c.sum[i],
                        "avg" => c.sum[i] / c.has[i] as f64,
                        "min" => c.min[i],
                        _ => c.max[i],
                    })
                }
            }
            "ratio" => {
                let (a, b) =
                    (mi(field.ok_or("ratio needs field")?)?, mi(q["field2"].as_str().ok_or("ratio needs field2")?)?);
                if c.sum.is_empty() || c.sum[b] == 0.0 { Value::Null } else { json!(c.sum[a] / c.sum[b]) }
            }
            other => return Err(format!("unknown metric {other}")),
        })
    }
}

mod finite {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn save<S: Serializer>(v: &[f64], s: S) -> Result<S::Ok, S::Error> {
        v.iter().map(|x| x.is_finite().then_some(*x)).collect::<Vec<_>>().serialize(s)
    }

    pub fn min<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<f64>, D::Error> {
        Ok(Vec::<Option<f64>>::deserialize(d)?.into_iter().map(|x| x.unwrap_or(f64::INFINITY)).collect())
    }

    pub fn max<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<f64>, D::Error> {
        Ok(Vec::<Option<f64>>::deserialize(d)?.into_iter().map(|x| x.unwrap_or(f64::NEG_INFINITY)).collect())
    }
}

/// One side of an interval: (value, inclusive).
type Bound = Option<(f64, bool)>;

impl Cube {
    /// Range conditions on a numeric field with buckets (and approximate
    /// quantiles): whole buckets from the cube, plus the edges the caller
    /// must still scan. None when the request has no such condition.
    fn try_range(&self, q: &Value, k: u8) -> Result<Option<Value>, String> {
        let s = &self.schema;
        let quantile = q["metric"].as_str() == Some("quantile");
        let nums: Vec<(String, String, f64)> =
            q["numeric"].as_array().into_iter().flatten().filter_map(Value::as_str).filter_map(parse_cmp).collect();
        let on_range: Vec<&(String, String, f64)> =
            nums.iter().filter(|(f, _, _)| s.ranges.iter().any(|r| &r.field == f)).collect();
        if on_range.is_empty() && !quantile {
            return Ok(None);
        }
        let field = match (on_range.first(), quantile) {
            (Some((f, _, _)), _) => f.clone(),
            (None, true) => q["field"].as_str().ok_or("quantile needs a field")?.to_string(),
            _ => return Ok(None),
        };
        let (ri, r) =
            s.ranges.iter().enumerate().find(|(_, r)| r.field == field).ok_or(format!("no buckets for {field}"))?;
        if on_range.iter().any(|(f, _, _)| *f != field) {
            return Err("ranges on two fields need a scan".into());
        }
        for scope in ["since", "until", "group", "groups_between", "id_range", "by"] {
            if !q[scope].is_null() {
                return Err(format!("a range with `{scope}` needs a scan"));
            }
        }
        // The other conditions (at most one filter field: blocks hold single values).
        let mut rest = q.clone();
        rest["numeric"] = Value::Array(
            nums.iter().filter(|(f, _, _)| *f != field).map(|(f, o, x)| Value::String(format!("{f}{o}{x}"))).collect(),
        );
        let conds = self.conditions(&rest)?;
        if conds.len() > 1 {
            return Err("a range with two filter fields needs a scan".into());
        }
        let cids: Vec<u32> = match conds.iter().next() {
            None => vec![0],
            Some((f, vs)) => vs.iter().map(|v| self.conds.single[&(*f, *v)]).collect(),
        };
        let bucket = |j: u64| -> Cell {
            let mut acc = Cell::default();
            for &c in &cids {
                if let Some(b) = self.block((k, RANGE_BASE | ((ri as u64) << 32) | j, c)) {
                    acc.merge(&b);
                }
            }
            acc
        };
        let top = r.buckets as u64 + 1;
        if quantile {
            if !on_range.is_empty() {
                return Err("a quantile within a range needs a scan".into());
            }
            if q["approx"].as_bool() != Some(true) {
                return Err("exact quantiles need a scan (ask with \"approx\": true for an estimate)".into());
            }
            let p = q["q"].as_f64().unwrap_or(0.5).clamp(0.0, 1.0);
            let cells: Vec<Cell> = (0..=top).map(bucket).collect();
            let n: u64 = cells.iter().map(|c| c.n).sum();
            if n == 0 {
                return Ok(Some(json!({"covered": true, "value": null, "count": 0})));
            }
            let target = (p * n as f64).ceil().max(1.0) as u64;
            let mut seen = 0;
            for (j, c) in cells.iter().enumerate() {
                seen += c.n;
                if seen >= target {
                    if j == 0 || j as u64 == top {
                        return Err("the quantile falls outside the buckets; it needs a scan".into());
                    }
                    let start = r.origin + (j as f64 - 1.0) * r.width;
                    return Ok(Some(json!({"covered": true, "value": start + r.width / 2.0, "approximate": true,
                                          "error_bound": r.width / 2.0, "count": n})));
                }
            }
            return Err("quantile not found".into());
        }
        // The interval the conditions allow.
        let (mut lo, mut hi): (Bound, Bound) = (None, None);
        for (_, op, x) in &on_range {
            let tighten_lo = |cur: Bound, v: f64, inc: bool| match cur {
                Some((c, ci)) if c > v || (c == v && !ci) => Some((c, ci)),
                _ => Some((v, inc)),
            };
            let tighten_hi = |cur: Bound, v: f64, inc: bool| match cur {
                Some((c, ci)) if c < v || (c == v && !ci) => Some((c, ci)),
                _ => Some((v, inc)),
            };
            match op.as_str() {
                ">=" => lo = tighten_lo(lo, *x, true),
                ">" => lo = tighten_lo(lo, *x, false),
                "<=" => hi = tighten_hi(hi, *x, true),
                "<" => hi = tighten_hi(hi, *x, false),
                "=" => {
                    lo = tighten_lo(lo, *x, true);
                    hi = tighten_hi(hi, *x, true);
                }
                _ => return Err(format!("`{op}` on {field} needs a scan")),
            }
        }
        // Whole buckets inside the interval.
        let inside_lo = |start: f64| match lo {
            None => true,
            Some((l, inc)) => start > l || (start == l && inc),
        };
        let inside_hi = |end: f64| match hi {
            None => true,
            Some((h, _)) => end <= h,
        };
        let mut full: Vec<u64> = Vec::new();
        if lo.is_none() && inside_hi(r.origin) {
            full.push(0);
        }
        for j in 1..top {
            let start = r.origin + (j as f64 - 1.0) * r.width;
            if inside_lo(start) && inside_hi(start + r.width) {
                full.push(j);
            }
        }
        let top_start = r.origin + r.buckets as f64 * r.width;
        if hi.is_none() && inside_lo(top_start) {
            full.push(top);
        }
        let mut acc = Cell::default();
        for &j in &full {
            acc.merge(&bucket(j));
        }
        let edge = |l: Bound, h: Bound| json!({"lo": l.map(|x| x.0), "lo_incl": l.map(|x| x.1), "hi": h.map(|x| x.0), "hi_incl": h.map(|x| x.1)});
        let bucket_start = |j: u64| if j == 0 { f64::NEG_INFINITY } else { r.origin + (j as f64 - 1.0) * r.width };
        let bucket_end = |j: u64| if j == top { f64::INFINITY } else { r.origin + j as f64 * r.width };
        let mut edges = Vec::new();
        match (full.first(), full.last()) {
            (Some(&a), Some(&b)) => {
                let (s0, e1) = (bucket_start(a), bucket_end(b));
                let left_empty = match lo {
                    None => s0 == f64::NEG_INFINITY,
                    Some((l, inc)) => s0 == l && inc,
                };
                if !left_empty {
                    edges.push(edge(lo, Some((s0, false))));
                }
                let right_empty = match hi {
                    None => e1 == f64::INFINITY,
                    Some((h, inc)) => e1 == h && !inc,
                };
                if !right_empty {
                    edges.push(edge(Some((e1, true)), hi));
                }
            }
            _ => edges.push(edge(lo, hi)),
        }
        let metric = q["metric"].as_str().unwrap_or("count");
        if edges.is_empty() {
            return Ok(Some(
                json!({"covered": true, "value": self.metric(&acc, metric, q["field"].as_str(), q)?, "count": acc.n}),
            ));
        }
        if matches!(metric, "min" | "max") && acc.min.iter().chain(&acc.max).any(|x| x.is_nan()) {
            return Err(format!("the {metric} changed with removed rows: needs a scan"));
        }
        let finite =
            |v: &[f64]| v.iter().map(|x| if x.is_finite() { json!(x) } else { Value::Null }).collect::<Vec<_>>();
        Ok(Some(json!({"covered": "partial", "field": field, "edges": edges, "buckets": full.len(),
                       "cell": {"n": acc.n, "sum": acc.sum, "min": finite(&acc.min), "max": finite(&acc.max), "has": acc.has, "bits": acc.bits}})))
    }

    /// The value of `metric` for a cell given as JSON (a partial answer merged with edges).
    pub fn metric_of(&self, cell: &Value, q: &Value) -> Result<Value, String> {
        let nums = |k: &str, inf: f64| -> Vec<f64> {
            cell[k].as_array().map(|a| a.iter().map(|x| x.as_f64().unwrap_or(inf)).collect()).unwrap_or_default()
        };
        let c = Cell {
            n: cell["n"].as_u64().unwrap_or(0),
            sum: nums("sum", 0.0),
            min: nums("min", f64::INFINITY),
            max: nums("max", f64::NEG_INFINITY),
            has: cell["has"]
                .as_array()
                .map(|a| a.iter().map(|x| x.as_u64().unwrap_or(0)).collect())
                .unwrap_or_default(),
            bits: cell["bits"]
                .as_array()
                .map(|a| a.iter().map(|x| x.as_u64().unwrap_or(0)).collect())
                .unwrap_or_default(),
        };
        self.metric(&c, q["metric"].as_str().unwrap_or("count"), q["field"].as_str(), q)
    }
}

fn parse_cmp(s: &str) -> Option<(String, String, f64)> {
    for op in [">=", "<=", "!=", ">", "<", "="] {
        if let Some((f, x)) = s.split_once(op) {
            return Some((f.trim().to_string(), op.to_string(), x.trim().parse().ok()?));
        }
    }
    None
}

fn op_holds(y: f64, op: &str, x: f64) -> bool {
    match op {
        ">=" => y >= x,
        "<=" => y <= x,
        ">" => y > x,
        "<" => y < x,
        "!=" => y != x,
        _ => y == x,
    }
}

#[cfg(test)]
mod tests {
    use super::Cell;

    #[test]
    fn merge_preserves_existing_adoption_of_an_incoming_measure_layout() {
        let mut prior = Cell::new(0, 0);
        prior.add(&[], None);
        let mut measured = Cell::new(1, 0);
        measured.add(&[Some(11.0)], None);

        prior.merge(&measured);
        assert_eq!(prior.n, 1);
        assert_eq!(prior.sum, [11.0]);
    }

    #[test]
    fn count_only_deltas_preserve_counts_and_distinct_tracking() {
        let mut prior = Cell::new(0, 1);
        for bit in [0, 0, 1] {
            prior.add(&[], Some(bit));
        }
        let mut delta = Cell::new(0, 1);
        delta.add(&[], Some(2));

        prior.merge(&delta);
        assert_eq!(prior.n, 4);
        assert_eq!(prior.bits, [0b111]);
        assert!(prior.sum.is_empty());

        assert!(prior.subtract(&delta));
        assert_eq!(prior.n, 3);
        assert!(!prior.subtract(&Cell::new(0, 1)));
        assert_eq!(prior.n, 3);
    }
}
