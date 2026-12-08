//! The bitmap search (v4): between the cube and the source. For requests the
//! cube cannot answer (a third condition on a cell, a filter with a group
//! and a day), bitmaps over the rows narrow the scan to the rows that can
//! match; the column store (files) or the mirror (databases) is then read
//! for those rows only, with every condition checked again, so answers are
//! exactly the scan's.
//!
//! Per kind, over the table's rows:
//! - fields with at most `DENSE` values: one bitmap per value (AND and OR a
//!   word at a time);
//! - the group, the day and other fields: the sorted rows of each value;
//! - rows changed since the index was built (`dirty`), always read, and
//!   rows deleted (`deleted`), never read. Rows added after the build are
//!   read too, until the index is rebuilt.

use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

use memmap2::Mmap;
use serde::{Deserialize, Serialize};

use super::dialect::after_prefix;
use super::request::{Req, op_holds};
use super::sqlgen::pad_day;
use super::store::parse_time;
use super::store::scan::{Stores, View, par};
use super::{Config, err};

/// Fields with at most this many values get a bitmap per value.
const DENSE: usize = 16;
/// Fields with more values than this are not indexed.
const MAX_KEYS: usize = 1 << 16;
/// The bitmaps answer when they narrow a request to at most this share of rows.
const SELECTIVE: f64 = 0.5;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FieldMeta {
    /// The request's field name ("group" for the group column).
    name: String,
    dense: bool,
    /// Keys are days since 1970 (the date column).
    day: bool,
    /// The column store's keys (dictionary codes or a number's bits).
    keys: Vec<u64>,
    /// Each key as a number, for comparisons.
    nums: Vec<Option<f64>>,
    counts: Vec<u64>,
    /// Postings: the first row position of each key.
    #[serde(default)]
    offsets: Vec<u64>,
    file: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KindMeta {
    rows: u64,
    /// Ids increase with rows (id ranges are row ranges).
    id_sorted: bool,
    fields: Vec<FieldMeta>,
}

struct KindIx {
    meta: KindMeta,
    maps: Vec<Option<Mmap>>,
    words: usize,
    dirty: Vec<u32>,
    deleted: Vec<u64>,
}

pub struct Index {
    kinds: HashMap<String, KindIx>,
}

pub fn dir(cfg: &Config) -> PathBuf {
    cfg.state_dir().join("index")
}

fn kind_dir(cfg: &Config, kind: &str) -> PathBuf {
    dir(cfg).join(kind.replace(['/', '\\', '.'], "_"))
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub kinds: usize,
    pub fields: usize,
    pub bytes: u64,
    pub ms: u64,
}

/// Days since 1970 of a date field's value, per key (text dates: per dictionary entry).
fn day_number(secs: f64) -> i64 {
    (secs / 86_400.0).floor() as i64
}

/// Build the index for every kind over `st` (the column store or the mirror).
/// With `keep_deleted` (the rows are the ones the old index described),
/// deleted rows stay deleted: the mirror keeps their place. A rewritten
/// mirror has no deleted rows, so the old marks would hide the wrong ones.
pub fn build(cfg: &Config, st: &Stores, keep_deleted: bool) -> Result<Report, String> {
    let started = std::time::Instant::now();
    let deleted: HashMap<String, Vec<u8>> = cfg
        .kinds
        .iter()
        .filter(|_| keep_deleted)
        .filter_map(|k| std::fs::read(kind_dir(cfg, &k.name).join("deleted.bits")).ok().map(|b| (k.name.clone(), b)))
        .collect();
    let _ = std::fs::remove_dir_all(dir(cfg));
    let (mut fields_n, mut bytes) = (0, 0u64);
    for k in &cfg.kinds {
        let v = View::new(cfg, st, &k.name)?;
        let rows = v.rows();
        let kd = kind_dir(cfg, &k.name);
        std::fs::create_dir_all(&kd).map_err(err)?;
        if let Some(b) = deleted.get(&k.name) {
            std::fs::write(kd.join("deleted.bits"), b).map_err(err)?;
        }
        let mut names: Vec<(String, bool)> = vec![("group".into(), false)];
        if let Some(dt) = &k.date {
            names.push((dt.clone(), true));
        }
        for f in cfg.all_filters() {
            if Some(&f) != k.group.as_ref() && !names.iter().any(|(n, _)| *n == f) {
                names.push((f, false));
            }
        }
        let mut metas = Vec::new();
        for (fi, (name, is_day)) in names.iter().enumerate() {
            let Some(a) = v.acc(name) else { continue };
            // Each row's key (day numbers for the date).
            let day_of_code: Option<Vec<Option<i64>>> =
                if *is_day { a.dict.map(|d| d.iter().map(|s| parse_time(s).map(day_number)).collect()) } else { None };
            let key = |r: usize| -> Option<u64> {
                if *is_day {
                    match &day_of_code {
                        Some(t) => (a.key)(r).and_then(|c| t[c as usize]).map(|x| x as u64),
                        None => (a.num)(r).map(|s| day_number(s) as u64),
                    }
                } else {
                    (a.key)(r)
                }
            };
            let parts = par(rows, |lo, hi| {
                let mut m: HashMap<u64, u64> = HashMap::new();
                for r in lo..hi {
                    if let Some(x) = key(r) {
                        *m.entry(x).or_default() += 1;
                        if m.len() > MAX_KEYS {
                            break;
                        }
                    }
                }
                m
            });
            let mut counts: HashMap<u64, u64> = HashMap::new();
            for p in parts {
                for (x, n) in p {
                    *counts.entry(x).or_default() += n;
                }
            }
            if counts.len() > MAX_KEYS || counts.is_empty() {
                continue;
            }
            let mut keys: Vec<u64> = counts.keys().copied().collect();
            keys.sort_unstable();
            let pos: HashMap<u64, u32> = keys.iter().enumerate().map(|(i, x)| (*x, i as u32)).collect();
            let nums: Vec<Option<f64>> = keys
                .iter()
                .map(|x| {
                    if *is_day {
                        Some(*x as i64 as f64)
                    } else {
                        match a.dict {
                            Some(d) => d[*x as usize].trim().parse().ok(),
                            None => Some(f64::from_bits(*x)),
                        }
                    }
                })
                .collect();
            // Each row's key position (u32::MAX: none).
            let mut codes = vec![u32::MAX; rows];
            {
                let chunk = rows.div_ceil(std::thread::available_parallelism().map_or(4, |n| n.get())).max(1 << 16);
                std::thread::scope(|s| {
                    for (t, out) in codes.chunks_mut(chunk).enumerate() {
                        let (key, pos) = (&key, &pos);
                        s.spawn(move || {
                            for (i, c) in out.iter_mut().enumerate() {
                                if let Some(x) = key(t * chunk + i) {
                                    *c = pos[&x];
                                }
                            }
                        });
                    }
                });
            }
            let dense = !*is_day && name != "group" && keys.len() <= DENSE;
            let file = format!("f{fi}.bin");
            let path = kd.join(&file);
            let mut offsets = Vec::new();
            if dense {
                let words = rows.div_ceil(64);
                let mut maps = vec![vec![0u64; words]; keys.len()];
                let wchunk = words.div_ceil(std::thread::available_parallelism().map_or(4, |n| n.get())).max(1024);
                std::thread::scope(|s| {
                    let mut per_value: Vec<std::slice::ChunksMut<u64>> =
                        maps.iter_mut().map(|m| m.chunks_mut(wchunk)).collect();
                    let mut t = 0;
                    loop {
                        let slices: Vec<&mut [u64]> = per_value.iter_mut().filter_map(|c| c.next()).collect();
                        if slices.len() != keys.len() {
                            break;
                        }
                        let codes = &codes;
                        let w0 = t * wchunk;
                        s.spawn(move || {
                            let mut slices = slices;
                            let n = slices[0].len();
                            // `w` indexes the slice of whichever code each row holds.
                            #[allow(clippy::needless_range_loop)]
                            for w in 0..n {
                                let base = (w0 + w) * 64;
                                for b in 0..64 {
                                    let r = base + b;
                                    if r >= codes.len() {
                                        break;
                                    }
                                    let c = codes[r];
                                    if c != u32::MAX {
                                        slices[c as usize][w] |= 1 << b;
                                    }
                                }
                            }
                        });
                        t += 1;
                    }
                });
                let mut f = std::io::BufWriter::with_capacity(1 << 22, File::create(&path).map_err(err)?);
                for m in &maps {
                    for w in m {
                        f.write_all(&w.to_le_bytes()).map_err(err)?;
                    }
                }
                f.flush().map_err(err)?;
            } else {
                let mut at = 0u64;
                for x in &keys {
                    offsets.push(at);
                    at += counts[x];
                }
                let mut fill = offsets.clone();
                let mut post = vec![0u32; at as usize];
                for (r, c) in codes.iter().enumerate() {
                    if *c != u32::MAX {
                        let o = &mut fill[*c as usize];
                        post[*o as usize] = r as u32;
                        *o += 1;
                    }
                }
                let mut f = std::io::BufWriter::with_capacity(1 << 22, File::create(&path).map_err(err)?);
                for r in &post {
                    f.write_all(&r.to_le_bytes()).map_err(err)?;
                }
                f.flush().map_err(err)?;
            }
            bytes += std::fs::metadata(&path).map_err(err)?.len();
            fields_n += 1;
            metas.push(FieldMeta {
                name: name.clone(),
                dense,
                day: *is_day,
                counts: keys.iter().map(|x| counts[x]).collect(),
                keys,
                nums,
                offsets,
                file,
            });
        }
        let id_sorted = k.id.as_deref().and_then(|i| v.acc(i)).is_some_and(|a| {
            let parts = par(rows, |lo, hi| {
                let mut prev = f64::NEG_INFINITY;
                let mut ok = true;
                for r in lo..hi {
                    match (a.num)(r) {
                        Some(x) if x > prev => prev = x,
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                // (first, last, sorted within)
                (if lo < hi { (a.num)(lo) } else { None }, if lo < hi { (a.num)(hi - 1) } else { None }, ok)
            });
            parts.iter().all(|p| p.2)
                && parts.windows(2).all(|w| match (w[0].1, w[1].0) {
                    (Some(a), Some(b)) => a < b,
                    _ => true,
                })
        });
        let meta = KindMeta { rows: rows as u64, id_sorted, fields: metas };
        std::fs::write(kd.join("meta.json"), serde_json::to_vec(&meta).map_err(err)?).map_err(err)?;
    }
    Ok(Report { kinds: cfg.kinds.len(), fields: fields_n, bytes, ms: started.elapsed().as_millis() as u64 })
}

fn read_u32s(p: &Path) -> Vec<u32> {
    std::fs::read(p).map(|b| b.as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c)).collect()).unwrap_or_default()
}

fn read_u64s(p: &Path) -> Vec<u64> {
    std::fs::read(p).map(|b| b.as_chunks::<8>().0.iter().map(|c| u64::from_le_bytes(*c)).collect()).unwrap_or_default()
}

/// Rows changed in place (`written`) and removed, recorded for the index.
pub fn mark(cfg: &Config, kind: &str, written: &[u32], removed: &[u32]) -> Result<(), String> {
    let kd = kind_dir(cfg, kind);
    if !kd.join("meta.json").exists() {
        return Ok(());
    }
    let mut deleted = read_u64s(&kd.join("deleted.bits"));
    let grow = |d: &mut Vec<u64>, r: u32| {
        if d.len() <= r as usize / 64 {
            d.resize(r as usize / 64 + 1, 0);
        }
    };
    // In log order a row may be removed and written again: last state wins,
    // and written rows are always read (`dirty`).
    for &r in removed {
        grow(&mut deleted, r);
        deleted[r as usize / 64] |= 1 << (r % 64);
    }
    for &r in written {
        grow(&mut deleted, r);
        deleted[r as usize / 64] &= !(1 << (r % 64));
    }
    let mut dirty = read_u32s(&kd.join("dirty.u32"));
    dirty.extend_from_slice(written);
    dirty.sort_unstable();
    dirty.dedup();
    let mut f = std::io::BufWriter::new(File::create(kd.join("dirty.u32")).map_err(err)?);
    for r in &dirty {
        f.write_all(&r.to_le_bytes()).map_err(err)?;
    }
    f.flush().map_err(err)?;
    let mut f = std::io::BufWriter::new(File::create(kd.join("deleted.bits")).map_err(err)?);
    for w in &deleted {
        f.write_all(&w.to_le_bytes()).map_err(err)?;
    }
    f.flush().map_err(err)?;
    Ok(())
}

/// Rows read on top of the bitmaps (changed or added since the build), per kind.
pub fn pending(cfg: &Config, kind: &str, rows_now: u64) -> u64 {
    let kd = kind_dir(cfg, kind);
    let Ok(meta) = std::fs::read(kd.join("meta.json")) else { return 0 };
    let Ok(meta) = serde_json::from_slice::<KindMeta>(&meta) else { return 0 };
    read_u32s(&kd.join("dirty.u32")).len() as u64 + rows_now.saturating_sub(meta.rows)
}

/// The rows' index state: the share of rows the bitmaps no longer describe.
pub fn stale_share(cfg: &Config, rows_now: &HashMap<String, u64>) -> f64 {
    let mut worst: f64 = 0.0;
    for k in &cfg.kinds {
        let n = rows_now.get(&k.name).copied().unwrap_or(0).max(1);
        worst = worst.max(pending(cfg, &k.name, n) as f64 / n as f64);
    }
    worst
}

/// One condition the index can narrow by.
enum Narrow {
    /// Bitmaps (any of these values).
    Dense(usize, Vec<usize>),
    /// Postings (any of these values).
    Post(usize, Vec<usize>),
    /// A row range.
    Range(usize, usize),
}

/// Rows in both sorted lists.
fn intersect(a: &[u32], b: &[u32]) -> Vec<u32> {
    let (mut i, mut j, mut out) = (0, 0, Vec::with_capacity(a.len().min(b.len())));
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

impl Index {
    /// The sorted rows of one value of a postings field.
    fn postings<'a>(&self, ix: &'a KindIx, fi: usize, vi: usize) -> &'a [u32] {
        let f = &ix.meta.fields[fi];
        let Some(m) = ix.maps[fi].as_ref() else { return &[] };
        let (a, n) = (f.offsets[vi] as usize, f.counts[vi] as usize);
        let bytes = &m[a * 4..(a + n) * 4];
        // SAFETY: the map is page-aligned and `a * 4` keeps u32 alignment;
        // the file holds little-endian u32s (the targets are little-endian).
        unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const u32, n) }
    }

    pub fn open(cfg: &Config) -> Result<Index, String> {
        let mut kinds = HashMap::new();
        for k in &cfg.kinds {
            let kd = kind_dir(cfg, &k.name);
            let meta: KindMeta = serde_json::from_slice(
                &std::fs::read(kd.join("meta.json")).map_err(|e| format!("no index for {}: {e}", k.name))?,
            )
            .map_err(err)?;
            let maps = meta
                .fields
                .iter()
                .map(|f| {
                    let file = File::open(kd.join(&f.file)).map_err(err)?;
                    if file.metadata().map_err(err)?.len() == 0 {
                        return Ok(None);
                    }
                    // SAFETY: index files are written once, before the index is opened.
                    Ok(Some(unsafe { Mmap::map(&file) }.map_err(err)?))
                })
                .collect::<Result<Vec<_>, String>>()?;
            let words = (meta.rows as usize).div_ceil(64);
            kinds.insert(
                k.name.clone(),
                KindIx {
                    dirty: read_u32s(&kd.join("dirty.u32")),
                    deleted: read_u64s(&kd.join("deleted.bits")),
                    meta,
                    maps,
                    words,
                },
            );
        }
        Ok(Index { kinds })
    }

    /// The rows that can match `r` (sorted), or None when the bitmaps do not
    /// narrow it enough (the caller asks the source).
    pub fn candidates(&self, v: &View, r: &Req) -> Option<Vec<u32>> {
        let ix = self.kinds.get(&r.kind)?;
        let rows_now = v.rows();
        let built = ix.meta.rows as usize;
        let field = |name: &str| -> Option<usize> {
            let name = if Some(name) == v.k.group.as_deref() { "group" } else { name };
            ix.meta.fields.iter().position(|f| f.name == name)
        };
        let mut narrows: Vec<Narrow> = Vec::new();
        let mut add = |fi: usize, vals: Vec<usize>| {
            if ix.meta.fields[fi].dense {
                narrows.push(Narrow::Dense(fi, vals));
            } else {
                narrows.push(Narrow::Post(fi, vals));
            }
        };
        let by_keys = |fi: usize, keys: &std::collections::HashSet<u64>| -> Vec<usize> {
            ix.meta.fields[fi].keys.iter().enumerate().filter(|(_, k)| keys.contains(k)).map(|(i, _)| i).collect()
        };
        let by_num = |fi: usize, ok: &dyn Fn(f64) -> bool| -> Vec<usize> {
            ix.meta.fields[fi].nums.iter().enumerate().filter(|(_, x)| x.is_some_and(ok)).map(|(i, _)| i).collect()
        };
        for (f, vals) in &r.wh {
            if let (Some(fi), Some(a)) = (field(f), v.acc(f)) {
                add(fi, by_keys(fi, &a.keys_of(vals)));
            }
        }
        for (f, op, x) in &r.nums {
            if let Some(fi) = field(f).filter(|fi| !ix.meta.fields[*fi].day) {
                add(fi, by_num(fi, &|y| op_holds(y, op, *x)));
            }
        }
        if let (Some(g), Some(fi), Some(a)) = (&r.group, field("group"), v.acc("group")) {
            add(fi, by_keys(fi, &a.keys_of(std::slice::from_ref(g))));
        }
        if let (Some((lo, hi)), Some(fi)) = (r.groups_between, field("group")) {
            add(fi, by_num(fi, &|y| y >= lo && y <= hi));
        }
        if (r.since.is_some() || r.until.is_some())
            && let Some(fi) = v.k.date.as_deref().and_then(field)
        {
            let lo = r.since.as_deref().map(|s| parse_time(&pad_day(s)).map(|t| day_number(t) as f64));
            let hi =
                r.until.as_deref().map(|u| after_prefix(u).and_then(|h| parse_time(&h)).map(|t| (t / 86_400.0).ceil()));
            if lo != Some(None) && hi != Some(None) {
                let (lo, hi) = (lo.flatten().unwrap_or(f64::NEG_INFINITY), hi.flatten().unwrap_or(f64::INFINITY));
                add(fi, by_num(fi, &|d| d >= lo && d < hi));
            }
        }
        if let (Some((a, b)), true) = (r.id_range, ix.meta.id_sorted)
            && let Some(acc) = v.k.id.as_deref().and_then(|i| v.acc(i))
        {
            let (a, b) = (a as f64, b as f64);
            let first = |pred: &dyn Fn(f64) -> bool| -> usize {
                let (mut lo, mut hi) = (0, built);
                while lo < hi {
                    let mid = (lo + hi) / 2;
                    if (acc.num)(mid).is_some_and(pred) {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                lo
            };
            narrows.push(Narrow::Range(first(&|x| x >= a), first(&|x| x > b)));
        }
        let est = |n: &Narrow| -> usize {
            match n {
                Narrow::Dense(fi, vs) | Narrow::Post(fi, vs) => {
                    vs.iter().map(|i| ix.meta.fields[*fi].counts[*i] as usize).sum()
                }
                Narrow::Range(a, b) => b.saturating_sub(*a),
            }
        };
        let best = narrows.iter().enumerate().min_by_key(|(_, n)| est(n)).map(|(i, _)| i)?;
        if est(&narrows[best]) as f64 > SELECTIVE * built.max(1) as f64 {
            return None;
        }
        let dense_word = |fi: usize, v: usize, w: usize| -> u64 {
            let m = ix.maps[fi].as_ref().map(|m| &m[..]).unwrap_or(&[]);
            let o = (v * ix.words + w) * 8;
            m.get(o..o + 8).map_or(0, |b| u64::from_le_bytes(b.try_into().unwrap()))
        };
        let dense_has = |fi: usize, vs: &[usize], r: usize| -> bool {
            r < built && vs.iter().any(|v| dense_word(fi, *v, r / 64) & (1 << (r % 64)) != 0)
        };
        let range = narrows.iter().find_map(|n| if let Narrow::Range(a, b) = n { Some((*a, *b)) } else { None });
        let mut out: Vec<u32> = match &narrows[best] {
            Narrow::Dense(..) => {
                let (w0, w1) = match range {
                    Some((a, b)) => (a / 64, b.div_ceil(64).min(ix.words)),
                    None => (0, ix.words),
                };
                let dense: Vec<(usize, &Vec<usize>)> = narrows
                    .iter()
                    .filter_map(|n| if let Narrow::Dense(fi, vs) = n { Some((*fi, vs)) } else { None })
                    .collect();
                let mut words = vec![u64::MAX; w1.saturating_sub(w0)];
                for (fi, vs) in &dense {
                    let m = ix.maps[*fi].as_ref().map(|m| &m[..]).unwrap_or(&[]);
                    let word = |v: usize, w: usize| -> u64 {
                        let o = (v * ix.words + w) * 8;
                        u64::from_le_bytes(m[o..o + 8].try_into().unwrap())
                    };
                    for (i, acc) in words.iter_mut().enumerate() {
                        let mut any = 0u64;
                        for v in vs.iter() {
                            any |= word(*v, w0 + i);
                        }
                        *acc &= any;
                    }
                }
                let mut rows = Vec::new();
                for (i, w) in words.iter().enumerate() {
                    let mut w = *w;
                    while w != 0 {
                        let b = w.trailing_zeros() as usize;
                        rows.push(((w0 + i) * 64 + b) as u32);
                        w &= w - 1;
                    }
                }
                rows
            }
            Narrow::Post(fi, vs) => {
                let mut rows: Vec<u32> = Vec::with_capacity(est(&narrows[best]));
                for &vi in vs {
                    rows.extend_from_slice(self.postings(ix, *fi, vi));
                }
                if vs.len() > 1 {
                    rows.sort_unstable();
                }
                rows
            }
            Narrow::Range(a, b) => (*a as u32..*b as u32).collect(),
        };
        let best_dense = matches!(narrows[best], Narrow::Dense(..));
        // Other postings first (they narrow most), then bitmaps and the range.
        for (i, n) in narrows.iter().enumerate() {
            if let Narrow::Post(fi, vs) = n
                && i != best
                && vs.len() <= 8
            {
                let lists: Vec<&[u32]> = vs.iter().map(|v| self.postings(ix, *fi, *v)).collect();
                let total: usize = lists.iter().map(|l| l.len()).sum();
                if total <= out.len() * 16 {
                    let mut other: Vec<u32> = lists.concat();
                    if lists.len() > 1 {
                        other.sort_unstable();
                    }
                    out = intersect(&out, &other);
                } else {
                    out.retain(|r| lists.iter().any(|l| l.binary_search(r).is_ok()));
                }
            }
        }
        for n in &narrows {
            match n {
                Narrow::Dense(fi, vs) if !best_dense => out.retain(|r| dense_has(*fi, vs, *r as usize)),
                Narrow::Range(a, b) => out.retain(|r| (*r as usize) >= *a && (*r as usize) < *b),
                _ => {}
            }
        }
        // Rows the bitmaps do not describe: changed since the build, or added after it.
        if !ix.dirty.is_empty() || rows_now > built {
            out.extend(ix.dirty.iter().copied().filter(|r| (*r as usize) < rows_now));
            out.extend(built as u32..rows_now as u32);
            out.sort_unstable();
            out.dedup();
        }
        if !ix.deleted.is_empty() {
            out.retain(|r| ix.deleted.get(*r as usize / 64).is_none_or(|w| w & (1 << (r % 64)) == 0));
        }
        Some(out)
    }
}
