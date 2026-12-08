//! A database source's request columns, kept by Casper (v4): the rows the
//! bitmap search reads. Written in the column store's format while the cube
//! build streams rows (each kind in id order), extended by updates, and
//! changed in place from the change log.
//!
//! Columns are the fields requests use, under their request names: the id,
//! the group, the date (as its day), the measures, the filter fields
//! (joined ones resolved) and the distinct-count field. Each column is
//! packed into the narrowest layout that keeps every value exact
//! (`store::pack`).

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::dialect::Ty;
use super::source::Val;
use super::store::pack::{self, Encoder, NumStats};
use super::store::scan::Stores;
use super::store::{self, ColMeta, Enc, Meta, NULL_CODE, Table};
use super::{Config, Field, KindMap, err};
use crate::cube2::Dims;

/// One column: its name, whether it holds text codes, and the slot of the
/// cube build's row it is read from.
#[derive(Debug, Clone)]
pub struct Col {
    pub name: String,
    pub ty: Ty,
    pub slot: usize,
}

impl Col {
    fn text(&self) -> bool {
        self.ty == Ty::Text
    }
}

/// The columns kept for one kind, given the cube build's row layout: group,
/// day, the facets, the bits field, the measures, then the id.
pub fn columns(cfg: &Config, d: &Dims, k: &KindMap) -> Vec<Col> {
    let nf = d.facets.len();
    let nb = d.base.len();
    let field_ty = |name: &str| match cfg.field(k, name) {
        Field::Col(_, ty) | Field::Joined(_, _, ty) if ty.numeric() => Ty::Float,
        _ => Ty::Text,
    };
    let mut out: Vec<Col> = Vec::new();
    let mut push = |name: &str, ty: Ty, slot: usize| {
        if !out.iter().any(|c| c.name == name) {
            out.push(Col { name: name.to_string(), ty, slot });
        }
    };
    if let Some(id) = &k.id {
        push(id, Ty::Float, 3 + nf + nb);
    }
    for (j, m) in d.base.iter().enumerate() {
        push(m, Ty::Float, 3 + nf + j);
    }
    if let Some(g) = &k.group {
        push(g, field_ty(g), 0);
    }
    if let Some(dt) = &k.date {
        push(dt, Ty::Text, 1);
    }
    for (i, (f, _)) in d.facets.iter().enumerate() {
        push(f, field_ty(f), 2 + i);
    }
    if let Some((f, _)) = &d.bits_field {
        push(f, field_ty(f), 2 + nf);
    }
    out
}

/// `columns`, in the order the kind's mirror already has them when it holds
/// the same ones (a learned change can move a field between roles). The id
/// stays first.
pub fn columns_for(cfg: &Config, d: &Dims, k: &KindMap) -> Vec<Col> {
    let mut cols = columns(cfg, d, k);
    if let Ok(m) = Meta::load(&dir(cfg, &k.table))
        && same_names(&m, &cols)
    {
        cols.sort_by_key(|c| m.columns.iter().position(|x| x.name == c.name));
    }
    cols
}

/// Whether the kind's mirror has exactly the columns the cube needs, at the
/// types it needs them.
pub fn holds(cfg: &Config, d: &Dims, k: &KindMap) -> bool {
    let cols = columns(cfg, d, k);
    Meta::load(&dir(cfg, &k.table)).is_ok_and(|m| {
        same_names(&m, &cols)
            && cols.iter().all(|c| m.columns.iter().any(|x| x.name == c.name && x.ty == c.ty))
            && m.columns.first().map(|x| &x.name) == cols.first().map(|c| &c.name)
    })
}

fn same_names(m: &Meta, cols: &[Col]) -> bool {
    let mut a: Vec<&str> = m.columns.iter().map(|c| c.name.as_str()).collect();
    let mut b: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    a.sort_unstable();
    b.sort_unstable();
    a == b
}

pub fn dir(cfg: &Config, table: &str) -> PathBuf {
    cfg.state_dir().join("mirror").join(table.replace(['/', '\\', '.'], "_"))
}

/// The mirror's tables, open (keyed by table name, as the store's are).
pub fn stores(cfg: &Config) -> Result<Stores, String> {
    let mut tables = HashMap::new();
    for k in &cfg.kinds {
        tables.insert(k.table.clone(), Table::open(&dir(cfg, &k.table))?);
    }
    Ok(Stores { tables })
}

/// One reader thread's rows, written as they stream.
pub struct Part {
    dir: PathBuf,
    cols: Vec<Col>,
    files: Vec<BufWriter<File>>,
    dicts: Vec<HashMap<String, u32>>,
    words: Vec<Vec<String>>,
    /// Number columns' layout stats, gathered as rows arrive.
    stats: Vec<NumStats>,
    pub rows: u64,
}

impl Part {
    pub fn new(dir: PathBuf, cols: &[Col]) -> Result<Part, String> {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).map_err(err)?;
        let files = (0..cols.len())
            .map(|i| File::create(store::col_file(&dir, i)).map(|f| BufWriter::with_capacity(1 << 20, f)).map_err(err))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Part {
            dir,
            cols: cols.to_vec(),
            files,
            dicts: vec![HashMap::new(); cols.len()],
            words: vec![Vec::new(); cols.len()],
            stats: cols.iter().map(|_| NumStats::default()).collect(),
            rows: 0,
        })
    }

    pub fn push(&mut self, row: &[Val]) -> Result<(), String> {
        for (i, c) in self.cols.iter().enumerate() {
            let v = &row[c.slot];
            if c.text() {
                let code = match v.text() {
                    None => NULL_CODE,
                    Some(s) => match self.dicts[i].get(&s) {
                        Some(x) => *x,
                        None => {
                            let x = self.words[i].len() as u32;
                            self.words[i].push(s.clone());
                            self.dicts[i].insert(s, x);
                            x
                        }
                    },
                };
                self.files[i].write_all(&code.to_le_bytes()).map_err(err)?;
            } else {
                let x = v.f64().unwrap_or(f64::NAN);
                self.stats[i].push(x);
                self.files[i].write_all(&x.to_le_bytes()).map_err(err)?;
            }
        }
        self.rows += 1;
        Ok(())
    }
}

fn part_bytes(p: &Part, i: usize) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    File::open(store::col_file(&p.dir, i)).and_then(|mut f| f.read_to_end(&mut bytes)).map_err(err)?;
    Ok(bytes)
}

fn part_nums(p: &Part, i: usize) -> Result<Vec<f64>, String> {
    Ok(part_bytes(p, i)?.as_chunks::<8>().0.iter().map(|c| f64::from_le_bytes(*c)).collect())
}

/// A text column's code for a row (`NULL_CODE`: missing), in any layout.
fn text_code(t: &Table, i: usize, r: usize) -> u64 {
    match &t.cols[i] {
        store::Col::Text { codes, .. } => codes.slice()[r] as u64,
        store::Col::Packed(p) => p.code(r).map_or(NULL_CODE as u64, |c| c as u64),
        store::Col::Num(_) => NULL_CODE as u64,
    }
}

fn num_of(t: &Table, i: usize, r: usize) -> f64 {
    t.num(i, r).unwrap_or(f64::NAN)
}

/// Write a whole number column in the narrowest layout: row `r` of `old`
/// (or `patch`'s value for it), then the parts' rows. `stats` already holds
/// the parts' values.
fn write_nums(
    path: &Path,
    old: Option<&Table>,
    i: usize,
    patch: &HashMap<usize, f64>,
    parts: &[Part],
    mut stats: NumStats,
) -> Result<Enc, String> {
    let old_rows = old.map_or(0, |t| t.rows());
    let value = |r: usize| patch.get(&r).copied().unwrap_or_else(|| num_of(old.unwrap(), i, r));
    for r in 0..old_rows {
        stats.push(value(r));
    }
    let enc = stats.choose();
    let e = Encoder::new(&enc);
    let code = |x: f64| e.num(x).ok_or_else(|| "a value does not fit the layout chosen from it".to_string());
    let mut w = pack::ColWriter::new(path, enc.width(false))?;
    for r in 0..old_rows {
        w.put(code(value(r))?)?;
    }
    for p in parts {
        for x in part_nums(p, i)? {
            w.put(code(x)?)?;
        }
    }
    w.done()?;
    Ok(enc)
}

/// Write a whole text column at the width its dictionary needs: row `r` of
/// `old` (or `patch`'s code for it), then the parts' codes.
fn write_codes(
    path: &Path,
    old: Option<&Table>,
    i: usize,
    patch: &HashMap<usize, u64>,
    enc: &Enc,
    new: &mut dyn FnMut(&mut pack::ColWriter) -> Result<(), String>,
) -> Result<(), String> {
    let mut w = pack::ColWriter::new(path, enc.width(true))?;
    if let Some(t) = old {
        for r in 0..t.rows() {
            w.put(patch.get(&r).copied().unwrap_or_else(|| text_code(t, i, r)))?;
        }
    }
    new(&mut w)?;
    w.done()
}

/// Append parts (in id order) to a kind's table; a new table unless `append`.
/// Columns are packed (`store::pack`): appends that fit a column's layout are
/// added to it, others rewrite it in a wider one.
pub fn finish(dir: &Path, name: &str, cols: &[Col], parts: Vec<Part>, append: bool) -> Result<u64, String> {
    let mut parts = parts;
    for p in &mut parts {
        for f in &mut p.files {
            f.flush().map_err(err)?;
        }
    }
    let old = match (append, Meta::load(dir)) {
        (true, Ok(m)) if m.columns.iter().map(|c| &c.name).eq(cols.iter().map(|c| &c.name)) => Some(m),
        _ => {
            let _ = std::fs::remove_dir_all(dir);
            std::fs::create_dir_all(dir).map_err(err)?;
            None
        }
    };
    let old_t = match &old {
        Some(_) => Some(Table::open(dir)?),
        None => None,
    };
    let old_rows = old.as_ref().map_or(0, |m| m.rows);
    let mut stats: Vec<NumStats> = (0..cols.len()).map(|_| NumStats::default()).collect();
    for p in &mut parts {
        for (i, s) in p.stats.drain(..).enumerate() {
            stats[i].absorb(s);
        }
    }
    let stats: Vec<std::sync::Mutex<Option<NumStats>>> =
        stats.into_iter().map(|s| std::sync::Mutex::new(Some(s))).collect();
    let (parts_ref, old_ref, old_t_ref) = (&parts, &old, &old_t);
    let one = |i: usize| -> Result<Enc, String> {
        let stats = stats[i].lock().map_err(|_| "a mirror column's stats were lost")?.take().unwrap_or_default();
        finish_col(dir, i, &cols[i], parts_ref, old_ref.as_ref(), old_t_ref.as_ref(), old_rows, stats)
    };
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get()).min(PACK_COLUMNS);
    let encs = super::build::run_jobs(&(0..cols.len()).collect::<Vec<_>>(), workers, |i| one(*i))?;
    let metas: Vec<ColMeta> =
        cols.iter().zip(encs).map(|(c, enc)| ColMeta { name: c.name.clone(), ty: c.ty, enc }).collect();
    drop(old_t);
    let added: u64 = parts.iter().map(|p| p.rows).sum();
    let meta = Meta {
        name: name.to_string(),
        rows: old_rows + added,
        columns: metas,
        sources: old.map(|m| m.sources).unwrap_or_default(),
    };
    meta.save(dir)?;
    for p in parts {
        let _ = std::fs::remove_dir_all(&p.dir);
    }
    Ok(added)
}

/// Mirror columns packed at once (each holds one part file in memory at a time).
const PACK_COLUMNS: usize = 8;

/// One column of `finish`: the parts appended to (or written as) column `i`.
#[allow(clippy::too_many_arguments)]
fn finish_col(
    dir: &Path,
    i: usize,
    c: &Col,
    parts: &[Part],
    old: Option<&Meta>,
    old_t: Option<&Table>,
    old_rows: u64,
    stats: NumStats,
) -> Result<Enc, String> {
    let path = store::col_file(dir, i);
    let prev = old.map(|m| m.columns[i].enc.clone());
    {
        let enc = if c.text() {
            let mut dict: Vec<String> = match old {
                Some(_) => {
                    serde_json::from_slice(&std::fs::read(store::dict_file(dir, i)).map_err(err)?).map_err(err)?
                }
                None => Vec::new(),
            };
            let mut pos: HashMap<String, u32> = dict.iter().enumerate().map(|(j, s)| (s.clone(), j as u32)).collect();
            let maps: Vec<Vec<u32>> = parts
                .iter()
                .map(|p| {
                    p.words[i]
                        .iter()
                        .map(|s| {
                            *pos.entry(s.clone()).or_insert_with(|| {
                                dict.push(s.clone());
                                dict.len() as u32 - 1
                            })
                        })
                        .collect()
                })
                .collect();
            let need = pack::text_enc(dict.len());
            let new_codes = |p: usize| -> Result<Vec<u64>, String> {
                Ok(part_bytes(&parts[p], i)?
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|ch| {
                        let code = u32::from_le_bytes(*ch);
                        if code == NULL_CODE { NULL_CODE as u64 } else { maps[p][code as usize] as u64 }
                    })
                    .collect())
            };
            let enc = match (&old_t, prev) {
                // Codes only grow: the old layout holds them while it is wide enough.
                (Some(_), Some(prev)) if prev.width(true) >= need.width(true) => {
                    let width = prev.width(true);
                    let out = std::fs::OpenOptions::new().append(true).open(&path).map_err(err)?;
                    // Rows past the meta's count (an interrupted append) are cut off first.
                    out.set_len(old_rows * width).map_err(err)?;
                    let mut out = std::io::BufWriter::with_capacity(1 << 20, out);
                    for p in 0..parts.len() {
                        for code in new_codes(p)? {
                            pack::put(&mut out, width, code).map_err(err)?;
                        }
                    }
                    out.flush().map_err(err)?;
                    prev
                }
                _ => {
                    write_codes(&path, old_t, i, &HashMap::new(), &need, &mut |w| {
                        for p in 0..parts.len() {
                            for code in new_codes(p)? {
                                w.put(code)?;
                            }
                        }
                        Ok(())
                    })?;
                    need
                }
            };
            std::fs::write(store::dict_file(dir, i), serde_json::to_vec(&dict).map_err(err)?).map_err(err)?;
            enc
        } else {
            let grown = match &prev {
                Some(prev) => {
                    let mut new = Vec::new();
                    for p in parts {
                        new.extend(part_nums(p, i)?);
                    }
                    pack::grow(prev, new.into_iter())
                }
                None => None,
            };
            match grown {
                // Rows past the meta's count are not read, so the grown table can wait for the meta.
                Some(prev) => {
                    let (e, width) = (Encoder::new(&prev), prev.width(false));
                    let out = std::fs::OpenOptions::new().append(true).open(&path).map_err(err)?;
                    out.set_len(old_rows * width).map_err(err)?;
                    let mut out = std::io::BufWriter::with_capacity(1 << 20, out);
                    for p in parts {
                        for x in part_nums(p, i)? {
                            pack::put(&mut out, width, e.num(x).unwrap_or(NULL_CODE as u64)).map_err(err)?;
                        }
                    }
                    out.flush().map_err(err)?;
                    prev
                }
                _ => write_nums(&path, old_t, i, &HashMap::new(), parts, stats)?,
            }
        };
        Ok(enc)
    }
}

/// A change to one row: its old version taken out (`-`) or new version put in (`+`).
pub struct Change {
    pub op: char,
    pub row: Vec<Val>,
}

/// What changing rows in place did: rows removed, rows rewritten.
#[derive(Debug, Default)]
pub struct Applied {
    pub removed: Vec<u32>,
    pub written: Vec<u32>,
    /// `+` rows whose id the mirror does not have (rows above the watermark).
    pub missing: u64,
}

/// Apply changes (in log order) to a kind's table. Rows are found by id
/// (the table is in id order).
pub fn apply(dir: &Path, cols: &[Col], changes: &[Change]) -> Result<Applied, String> {
    let mut out = Applied::default();
    if changes.is_empty() {
        return Ok(out);
    }
    let t = Table::open(dir)?;
    let mut meta = Meta::load(dir)?;
    let id_col = 0;
    let n = t.rows();
    let find = |id: f64| -> Option<usize> {
        let (mut lo, mut hi) = (0, n);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if t.num(id_col, mid).is_some_and(|x| x < id) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo < n && t.num(id_col, lo) == Some(id)).then_some(lo)
    };
    // Each column's new values, in log order (the last for a row wins).
    let mut nums: Vec<Vec<(usize, f64)>> = vec![Vec::new(); cols.len()];
    let mut texts: Vec<Vec<(usize, Option<String>)>> = vec![Vec::new(); cols.len()];
    for ch in changes {
        let Some(id) = ch.row[cols[id_col].slot].f64() else { continue };
        let Some(r) = find(id) else {
            if ch.op == '+' {
                out.missing += 1;
            }
            continue;
        };
        if ch.op == '-' {
            out.removed.push(r as u32);
            continue;
        }
        for (i, c) in cols.iter().enumerate() {
            let v = &ch.row[c.slot];
            if c.text() {
                texts[i].push((r, v.text()));
            } else {
                nums[i].push((r, v.f64().unwrap_or(f64::NAN)));
            }
        }
        out.written.push(r as u32);
    }
    let mut meta_changed = false;
    for (i, c) in cols.iter().enumerate() {
        let path = store::col_file(dir, i);
        let enc = meta.columns[i].enc.clone();
        if c.text() {
            if texts[i].is_empty() {
                continue;
            }
            let mut d: Vec<String> =
                serde_json::from_slice(&std::fs::read(store::dict_file(dir, i)).map_err(err)?).map_err(err)?;
            let before = d.len();
            let mut pos: HashMap<String, u32> = d.iter().enumerate().map(|(j, s)| (s.clone(), j as u32)).collect();
            let codes: Vec<(usize, u64)> = texts[i]
                .drain(..)
                .map(|(r, s)| {
                    let code = match s {
                        None => NULL_CODE,
                        Some(s) => *pos.entry(s.clone()).or_insert_with(|| {
                            d.push(s);
                            d.len() as u32 - 1
                        }),
                    };
                    (r, code as u64)
                })
                .collect();
            let need = pack::text_enc(d.len());
            if need.width(true) <= enc.width(true) {
                patch_in_place(&path, enc.width(true), &codes)?;
            } else {
                let patch: HashMap<usize, u64> = codes.into_iter().collect();
                write_codes(&path, Some(&t), i, &patch, &need, &mut |_| Ok(()))?;
                meta.columns[i].enc = need;
                meta_changed = true;
            }
            if d.len() != before {
                std::fs::write(store::dict_file(dir, i), serde_json::to_vec(&d).map_err(err)?).map_err(err)?;
            }
        } else {
            if nums[i].is_empty() {
                continue;
            }
            match pack::grow(&enc, nums[i].iter().map(|(_, x)| *x)) {
                Some(grown) => {
                    let e = Encoder::new(&grown);
                    let codes: Vec<(usize, u64)> = nums[i]
                        .iter()
                        .map(|(r, x)| e.num(*x).map(|c| (*r, c)).ok_or("a value does not fit the grown layout"))
                        .collect::<Result<_, _>>()?;
                    // The meta first: extra table entries are harmless, codes without them are not.
                    if grown != enc {
                        meta.columns[i].enc = grown.clone();
                        meta.save(dir)?;
                    }
                    patch_in_place(&path, grown.width(false), &codes)?;
                }
                None => {
                    let patch: HashMap<usize, f64> = nums[i].iter().copied().collect();
                    meta.columns[i].enc = write_nums(&path, Some(&t), i, &patch, &[], NumStats::default())?;
                    meta_changed = true;
                }
            }
        }
    }
    if meta_changed {
        meta.save(dir)?;
    }
    Ok(out)
}

/// Overwrite rows' codes in a column file of `width`-byte values.
fn patch_in_place(path: &Path, width: u64, codes: &[(usize, u64)]) -> Result<(), String> {
    let mut f = std::fs::OpenOptions::new().write(true).open(path).map_err(err)?;
    let mut buf = Vec::with_capacity(8);
    for (r, code) in codes {
        buf.clear();
        pack::put(&mut buf, width, *code).map_err(err)?;
        f.seek(SeekFrom::Start(*r as u64 * width)).map_err(err)?;
        f.write_all(&buf).map_err(err)?;
    }
    Ok(())
}
