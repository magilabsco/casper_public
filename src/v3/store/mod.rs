//! Casper's own column store for CSV and JSON files.
//!
//! A table is a directory: `meta.json`, one file per column, memory-mapped.
//! Numbers and times are `f64` (times as seconds since 1970, NaN = missing);
//! text is `u32` codes into a dictionary (`u32::MAX` = missing). Row numbers
//! (`__row`, from 1) serve as ids when the file has none.

pub mod ingest;
pub mod pack;
pub mod scan;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use memmap2::Mmap;
use serde::{Deserialize, Serialize};

use super::dialect::Ty;
use super::err;

pub const NULL_CODE: u32 = u32::MAX;
/// The implicit row-number column.
pub const ROW: &str = "__row";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColMeta {
    pub name: String,
    pub ty: Ty,
    #[serde(default, skip_serializing_if = "Enc::is_plain")]
    pub enc: Enc,
}

/// How a column's values are laid out. The file store writes `Plain`; the
/// mirror packs each column into the narrowest layout that gives back every
/// value exactly (see `pack`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Enc {
    /// `f64` numbers, or `u32` text codes.
    #[default]
    Plain,
    /// Text codes in `width` bytes (all bits set: missing).
    Codes { width: u8 },
    /// Numbers with few values: codes in `width` bytes into `values`.
    Values { width: u8, values: Vec<f64> },
    /// Numbers with at most `decimals` decimals: a `u32` k stands for
    /// `pack::scaled(base, k, decimals)` (`u32::MAX`: missing).
    Scaled { decimals: u8, base: i64 },
}

impl Enc {
    pub fn is_plain(&self) -> bool {
        *self == Enc::Plain
    }

    /// Bytes per row (`text`: the column holds text codes).
    pub fn width(&self, text: bool) -> u64 {
        match self {
            Enc::Plain => {
                if text {
                    4
                } else {
                    8
                }
            }
            Enc::Codes { width } | Enc::Values { width, .. } => *width as u64,
            Enc::Scaled { .. } => 4,
        }
    }
}

/// How much of a source file is in the table (appends read from `offset`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceMark {
    pub path: String,
    pub format: String,
    pub offset: u64,
    /// A hash of the file's first bytes: a changed head means a rewrite.
    pub head: u64,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Meta {
    pub name: String,
    pub rows: u64,
    pub columns: Vec<ColMeta>,
    pub sources: Vec<SourceMark>,
}

impl Meta {
    pub fn load(dir: &Path) -> Result<Meta, String> {
        let p = dir.join("meta.json");
        serde_json::from_slice(&std::fs::read(&p).map_err(|e| format!("read {}: {e}", p.display()))?).map_err(err)
    }

    pub fn save(&self, dir: &Path) -> Result<(), String> {
        std::fs::write(dir.join("meta.json"), serde_json::to_vec_pretty(self).map_err(err)?).map_err(err)
    }
}

pub fn col_file(dir: &Path, i: usize) -> PathBuf {
    dir.join(format!("c{i}.col"))
}

pub fn dict_file(dir: &Path, i: usize) -> PathBuf {
    dir.join(format!("c{i}.dict.json"))
}

/// One column, mapped.
pub enum Col {
    Num(Mapped<f64>),
    Text {
        codes: Mapped<u32>,
        dict: Vec<String>,
    },
    /// A packed column (the mirror's), read through `pack::Packed`.
    Packed(pack::Packed),
}

/// A memory-mapped array of plain values.
pub struct Mapped<T> {
    map: Option<Mmap>,
    len: usize,
    _t: std::marker::PhantomData<T>,
}

impl<T: Copy> Mapped<T> {
    pub(crate) fn open(path: &Path, rows: usize) -> Result<Mapped<T>, String> {
        let file = std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        let size = file.metadata().map_err(err)?.len() as usize;
        let len = (size / std::mem::size_of::<T>()).min(rows);
        // SAFETY: column files are only appended to by ingest, which writes past `len`.
        let map = if size == 0 { None } else { Some(unsafe { Mmap::map(&file) }.map_err(err)?) };
        Ok(Mapped { map, len, _t: std::marker::PhantomData })
    }

    pub fn slice(&self) -> &[T] {
        match &self.map {
            // SAFETY: mmaps are page-aligned and the file holds at least `len` values.
            Some(m) => unsafe { std::slice::from_raw_parts(m.as_ptr() as *const T, self.len) },
            None => &[],
        }
    }
}

pub struct Table {
    pub meta: Meta,
    pub cols: Vec<Col>,
    index: HashMap<String, usize>,
}

impl Table {
    pub fn open(dir: &Path) -> Result<Table, String> {
        let meta = Meta::load(dir)?;
        let rows = meta.rows as usize;
        let mut cols = Vec::new();
        for (i, c) in meta.columns.iter().enumerate() {
            let dict = || -> Result<Vec<String>, String> {
                serde_json::from_slice(&std::fs::read(dict_file(dir, i)).map_err(err)?).map_err(err)
            };
            cols.push(match (&c.enc, c.ty) {
                (Enc::Plain, Ty::Text) => Col::Text { codes: Mapped::open(&col_file(dir, i), rows)?, dict: dict()? },
                (Enc::Plain, _) => Col::Num(Mapped::open(&col_file(dir, i), rows)?),
                (enc, ty) => Col::Packed(pack::Packed::open(
                    &col_file(dir, i),
                    rows,
                    enc.clone(),
                    if ty == Ty::Text { dict()? } else { Vec::new() },
                )?),
            });
        }
        let index = meta.columns.iter().enumerate().map(|(i, c)| (c.name.clone(), i)).collect();
        Ok(Table { meta, cols, index })
    }

    pub fn rows(&self) -> usize {
        self.meta.rows as usize
    }

    pub fn col(&self, name: &str) -> Option<usize> {
        self.index.get(name).copied()
    }

    pub fn ty(&self, c: usize) -> Ty {
        self.meta.columns[c].ty
    }

    /// The text of a value (numbers as integers when whole, times as ISO).
    pub fn text(&self, c: usize, row: usize) -> Option<String> {
        match &self.cols[c] {
            Col::Text { codes, dict } => {
                let code = codes.slice()[row];
                (code != NULL_CODE).then(|| dict[code as usize].clone())
            }
            Col::Num(v) => {
                let x = v.slice()[row];
                (!x.is_nan()).then(|| fmt_value(x, self.ty(c)))
            }
            Col::Packed(p) => match &p.enc {
                Enc::Codes { .. } => p.code(row).map(|k| p.dict[k as usize].clone()),
                _ => p.num(row).map(|x| fmt_value(x, self.ty(c))),
            },
        }
    }

    pub fn num(&self, c: usize, row: usize) -> Option<f64> {
        match &self.cols[c] {
            Col::Num(v) => {
                let x = v.slice()[row];
                (!x.is_nan()).then_some(x)
            }
            Col::Text { codes, dict } => {
                let code = codes.slice()[row];
                if code == NULL_CODE { None } else { dict[code as usize].trim().parse().ok() }
            }
            Col::Packed(p) => match &p.enc {
                Enc::Codes { .. } => p.code(row).and_then(|k| p.dict[k as usize].trim().parse().ok()),
                _ => p.num(row),
            },
        }
    }
}

/// A number or time as text: whole numbers without a fraction, times as
/// `YYYY-MM-DD HH:MM:SS`.
pub fn fmt_value(x: f64, ty: Ty) -> String {
    if ty == Ty::Time {
        return fmt_time(x);
    }
    if x.fract() == 0.0 && x.abs() < 9e15 { format!("{}", x as i64) } else { format!("{x}") }
}

// ---- dates ---------------------------------------------------------------------------

/// Days since 1970-01-01 of a civil date (proleptic Gregorian).
pub fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y } as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    ((if m <= 2 { y + 1 } else { y }) as i32, m, d)
}

fn digits(b: &[u8]) -> Option<u32> {
    if b.is_empty() || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(b.iter().fold(0u32, |a, c| a * 10 + (c - b'0') as u32))
}

/// `YYYY-MM-DD`, optionally with `[T ]HH:MM[:SS[.fff]]` and `Z` or `±HH[:MM]`
/// (converted to UTC); also `/` between date parts. Seconds since 1970.
pub fn parse_time(s: &str) -> Option<f64> {
    let b = s.trim().as_bytes();
    if b.len() < 10 || !(b[4] == b'-' || b[4] == b'/') || b[7] != b[4] {
        return None;
    }
    let (y, m, d) = (digits(&b[0..4])?, digits(&b[5..7])?, digits(&b[8..10])?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let mut secs = days_from_civil(y as i32, m, d) as f64 * 86_400.0;
    let rest = &b[10..];
    if rest.is_empty() {
        return Some(secs);
    }
    if !(rest[0] == b'T' || rest[0] == b' ') || rest.len() < 6 || rest[3] != b':' {
        return None;
    }
    let (h, mi) = (digits(&rest[1..3])?, digits(&rest[4..6])?);
    secs += (h * 3600 + mi * 60) as f64;
    let mut i = 6;
    if rest.len() >= 9 && rest[6] == b':' {
        secs += digits(&rest[7..9])? as f64;
        i = 9;
        if rest.len() > 9 && rest[9] == b'.' {
            let end = rest[10..].iter().position(|c| !c.is_ascii_digit()).map_or(rest.len(), |p| p + 10);
            let frac = &rest[10..end];
            if !frac.is_empty() {
                secs += std::str::from_utf8(frac).ok()?.parse::<f64>().ok()? / 10f64.powi(frac.len() as i32);
            }
            i = end;
        }
    }
    let tz = &rest[i..];
    match tz {
        [] | [b'Z'] => {}
        [sign @ (b'+' | b'-'), ..] if tz.len() >= 3 => {
            let hh = digits(&tz[1..3])?;
            let mm = match tz.len() {
                6 if tz[3] == b':' => digits(&tz[4..6])?,
                5 => digits(&tz[3..5])?,
                3 => 0,
                _ => return None,
            };
            let off = (hh * 3600 + mm * 60) as f64;
            secs += if *sign == b'+' { -off } else { off };
        }
        _ => return None,
    }
    Some(secs)
}

pub fn fmt_time(secs: f64) -> String {
    let days = (secs / 86_400.0).floor() as i64;
    let (y, m, d) = civil_from_days(days);
    let rem = secs - days as f64 * 86_400.0;
    let whole = rem.floor() as i64;
    let (h, mi, s) = (whole / 3600, whole / 60 % 60, whole % 60);
    let frac = rem - whole as f64;
    if frac > 1e-9 {
        let f = format!("{frac:.6}");
        format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}{}", f.trim_start_matches('0').trim_end_matches('0'))
    } else {
        format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{s:02}")
    }
}

/// `YYYY-MM-DD` of seconds since 1970.
pub fn day_of(secs: f64) -> String {
    let (y, m, d) = civil_from_days((secs / 86_400.0).floor() as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_round_trip() {
        for z in [-800_000i64, -1, 0, 1, 19_000, 20_000, 2_000_000] {
            let (y, m, d) = civil_from_days(z);
            assert_eq!(days_from_civil(y, m, d), z);
        }
        assert_eq!(parse_time("1970-01-02"), Some(86_400.0));
        assert_eq!(parse_time("2024-03-01 10:20:30"), Some(days_from_civil(2024, 3, 1) as f64 * 86_400.0 + 37_230.0));
        assert_eq!(parse_time("2024-03-01T10:20:30Z"), parse_time("2024-03-01 10:20:30"));
        assert_eq!(parse_time("2024-03-01T12:20:30+02:00"), parse_time("2024-03-01 10:20:30"));
        assert_eq!(parse_time("2024-03-01 10:20:30.25").map(|x| x.fract()), Some(0.25));
        assert_eq!(parse_time("2024-13-01"), None);
        assert_eq!(parse_time("hello world"), None);
        assert_eq!(fmt_time(parse_time("2024-03-01 10:20:30").unwrap()), "2024-03-01 10:20:30");
        assert_eq!(day_of(parse_time("2024-02-29 23:59:59").unwrap()), "2024-02-29");
    }
}
