//! Packed columns (the mirror's): each column in the narrowest layout that
//! gives back every value exactly.
//!
//! - text: dictionary codes in 1 or 2 bytes when the dictionary is small;
//! - numbers with at most 65,534 values: codes into a table of the values;
//! - numbers with few decimals (money, distances, ids): a `u32` offset from
//!   the column's lowest value, in units of `10^-decimals`;
//! - anything else: plain `f64`.
//!
//! A layout is only chosen when every value decodes to the same bits it was
//! written from (`-0.0` reads back as `0.0`); a value that does not fit an
//! existing layout makes the caller rewrite the column in a wider one.

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::Path;

use super::{Enc, Mapped, NULL_CODE};
use crate::v3::err;

/// Values up to this many get a table (one code kept for "missing").
const MAX_VALUES: usize = u16::MAX as usize - 1;
/// Decimals tried for the scaled layout.
const MAX_DECIMALS: u8 = 4;

const POW10: [f64; MAX_DECIMALS as usize + 1] = [1.0, 10.0, 100.0, 1_000.0, 10_000.0];

/// The number a scaled code stands for. Writing and reading both go through
/// here, so a value is only packed when this gives its bits back.
#[inline]
pub fn scaled(base: i64, k: u32, decimals: u8) -> f64 {
    (base + k as i64) as f64 / POW10[decimals as usize]
}

/// Text codes: 1 byte below 255 entries, 2 below 65,535, else plain.
pub fn text_enc(dict_len: usize) -> Enc {
    if dict_len < u8::MAX as usize {
        Enc::Codes { width: 1 }
    } else if dict_len < u16::MAX as usize {
        Enc::Codes { width: 2 }
    } else {
        Enc::Plain
    }
}

/// Picks a number column's layout from its values, in one pass.
pub struct NumStats {
    distinct: HashSet<u64>,
    many: bool,
    /// Per decimals: whether every value fits, and the lowest and highest k.
    scaled: Vec<(bool, i64, i64)>,
}

impl Default for NumStats {
    fn default() -> Self {
        NumStats {
            distinct: HashSet::new(),
            many: false,
            scaled: vec![(true, i64::MAX, i64::MIN); MAX_DECIMALS as usize + 1],
        }
    }
}

impl NumStats {
    pub fn push(&mut self, x: f64) {
        if x.is_nan() {
            return;
        }
        let x = x + 0.0;
        if !self.many {
            self.distinct.insert(x.to_bits());
            if self.distinct.len() > MAX_VALUES {
                self.many = true;
                self.distinct = HashSet::new();
            }
        }
        for (d, s) in self.scaled.iter_mut().enumerate() {
            if !s.0 {
                continue;
            }
            let k = (x * POW10[d]).round();
            if !k.is_finite() || k.abs() > 9.0e15 || (k / POW10[d]).to_bits() != x.to_bits() {
                s.0 = false;
                continue;
            }
            let k = k as i64;
            s.1 = s.1.min(k);
            s.2 = s.2.max(k);
        }
    }

    /// Add another set of values' stats (as if its values were pushed here).
    pub fn absorb(&mut self, o: NumStats) {
        if o.many {
            self.many = true;
        }
        if !self.many {
            self.distinct.extend(o.distinct);
            if self.distinct.len() > MAX_VALUES {
                self.many = true;
            }
        }
        if self.many {
            self.distinct = HashSet::new();
        }
        for (s, t) in self.scaled.iter_mut().zip(o.scaled) {
            *s = (s.0 && t.0, s.1.min(t.1), s.2.max(t.2));
        }
    }

    pub fn choose(self) -> Enc {
        if !self.many {
            let mut values: Vec<f64> = self.distinct.into_iter().map(f64::from_bits).collect();
            values.sort_by(|a, b| a.total_cmp(b));
            let width = if values.len() < u8::MAX as usize { 1 } else { 2 };
            return Enc::Values { width, values };
        }
        for (d, (ok, lo, hi)) in self.scaled.into_iter().enumerate() {
            if ok && lo <= hi && hi - lo < u32::MAX as i64 {
                return Enc::Scaled { decimals: d as u8, base: lo };
            }
        }
        Enc::Plain
    }
}

/// Writes values in a layout; `None` when a value does not fit it.
/// `enc` with room for `xs`, when it can take them without moving any code:
/// a value table gains the new values at its end while its width allows.
pub fn grow(enc: &Enc, xs: impl Iterator<Item = f64>) -> Option<Enc> {
    let e = Encoder::new(enc);
    let Enc::Values { width, values } = enc else {
        return xs.into_iter().all(|x| e.num(x).is_some()).then(|| enc.clone());
    };
    let cap = if *width == 1 { u8::MAX as usize - 1 } else { MAX_VALUES };
    let mut values = values.clone();
    let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
    for x in xs {
        if x.is_nan() || e.num(x).is_some() || !seen.insert(x.to_bits()) {
            continue;
        }
        values.push(x);
        if values.len() > cap {
            return None;
        }
    }
    Some(Enc::Values { width: *width, values })
}

pub enum Encoder {
    Plain,
    Values { width: u8, pos: HashMap<u64, u32> },
    Scaled { decimals: u8, base: i64 },
}

impl Encoder {
    pub fn new(enc: &Enc) -> Encoder {
        match enc {
            Enc::Values { width, values } => Encoder::Values {
                width: *width,
                pos: values.iter().enumerate().map(|(i, v)| (v.to_bits(), i as u32)).collect(),
            },
            Enc::Scaled { decimals, base } => Encoder::Scaled { decimals: *decimals, base: *base },
            _ => Encoder::Plain,
        }
    }

    /// A number's code (`NULL_CODE` for missing); plain columns take the bits.
    pub fn num(&self, x: f64) -> Option<u64> {
        if x.is_nan() {
            return Some(match self {
                Encoder::Plain => f64::NAN.to_bits(),
                _ => NULL_CODE as u64,
            });
        }
        let x = x + 0.0;
        match self {
            Encoder::Plain => Some(x.to_bits()),
            Encoder::Values { pos, .. } => pos.get(&x.to_bits()).map(|c| *c as u64),
            Encoder::Scaled { decimals, base } => {
                let k = (x * POW10[*decimals as usize]).round() as i64 - base;
                if !(0..u32::MAX as i64).contains(&k) {
                    return None;
                }
                (scaled(*base, k as u32, *decimals).to_bits() == x.to_bits()).then_some(k as u64)
            }
        }
    }
}

/// Bytes of one value: `code` from `Encoder::num` (or a text code) in `width` bytes.
pub fn put(out: &mut impl Write, width: u64, code: u64) -> std::io::Result<()> {
    match width {
        1 => out.write_all(&[if code == NULL_CODE as u64 { u8::MAX } else { code as u8 }]),
        2 => out.write_all(&(if code == NULL_CODE as u64 { u16::MAX } else { code as u16 }).to_le_bytes()),
        4 => out.write_all(&(code as u32).to_le_bytes()),
        _ => out.write_all(&code.to_le_bytes()),
    }
}

/// The codes of a packed column, mapped.
pub enum Lanes {
    U8(Mapped<u8>),
    U16(Mapped<u16>),
    U32(Mapped<u32>),
}

/// A code type: its "missing" value and its index.
pub trait Lane: Copy + Send + Sync {
    const NULL: Self;
    fn idx(self) -> usize;
}

impl Lane for u8 {
    const NULL: u8 = u8::MAX;
    fn idx(self) -> usize {
        self as usize
    }
}

impl Lane for u16 {
    const NULL: u16 = u16::MAX;
    fn idx(self) -> usize {
        self as usize
    }
}

impl Lane for u32 {
    const NULL: u32 = u32::MAX;
    fn idx(self) -> usize {
        self as usize
    }
}

pub struct Packed {
    pub lanes: Lanes,
    pub enc: Enc,
    /// Text columns: the dictionary.
    pub dict: Vec<String>,
}

impl Packed {
    pub fn open(path: &Path, rows: usize, enc: Enc, dict: Vec<String>) -> Result<Packed, String> {
        let lanes = match enc.width(false) {
            1 => Lanes::U8(Mapped::open(path, rows)?),
            2 => Lanes::U16(Mapped::open(path, rows)?),
            4 => Lanes::U32(Mapped::open(path, rows)?),
            w => return Err(format!("{}: no packed layout is {w} bytes wide", path.display())),
        };
        Ok(Packed { lanes, enc, dict })
    }

    /// The row's code (None: missing).
    #[inline]
    pub fn code(&self, r: usize) -> Option<u32> {
        fn get<T: Lane + PartialEq>(m: &Mapped<T>, r: usize) -> Option<u32> {
            let x = m.slice()[r];
            (x != T::NULL).then(|| x.idx() as u32)
        }
        match &self.lanes {
            Lanes::U8(m) => get(m, r),
            Lanes::U16(m) => get(m, r),
            Lanes::U32(m) => get(m, r),
        }
    }

    /// The row's number (numeric layouts).
    pub fn num(&self, r: usize) -> Option<f64> {
        let k = self.code(r)?;
        match &self.enc {
            Enc::Values { values, .. } => values.get(k as usize).copied(),
            Enc::Scaled { decimals, base } => Some(scaled(*base, k, *decimals)),
            _ => None,
        }
    }
}

/// A column file being written; it replaces `path` once complete.
pub struct ColWriter {
    path: std::path::PathBuf,
    tmp: std::path::PathBuf,
    out: std::io::BufWriter<std::fs::File>,
    width: u64,
}

impl ColWriter {
    pub fn new(path: &Path, width: u64) -> Result<ColWriter, String> {
        let tmp = path.with_extension("col.tmp");
        let out = std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(&tmp).map_err(err)?);
        Ok(ColWriter { path: path.to_path_buf(), tmp, out, width })
    }

    pub fn put(&mut self, code: u64) -> Result<(), String> {
        put(&mut self.out, self.width, code).map_err(err)
    }

    pub fn done(mut self) -> Result<(), String> {
        self.out.flush().map_err(err)?;
        drop(self.out);
        std::fs::rename(&self.tmp, &self.path).map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(xs: &[f64]) -> Enc {
        let mut s = NumStats::default();
        for x in xs {
            s.push(*x);
        }
        let enc = s.choose();
        let e = Encoder::new(&enc);
        for x in xs {
            let k = e.num(*x).expect("every value fits the layout chosen from it");
            let back = match &enc {
                Enc::Values { values, .. } => (k != NULL_CODE as u64).then(|| values[k as usize]),
                Enc::Scaled { decimals, base } => (k != NULL_CODE as u64).then(|| scaled(*base, k as u32, *decimals)),
                _ => Some(f64::from_bits(k)).filter(|v| !v.is_nan()),
            };
            match back {
                None => assert!(x.is_nan()),
                Some(b) => assert_eq!(b.to_bits(), (x + 0.0).to_bits(), "{x} came back as {b}"),
            }
        }
        enc
    }

    #[test]
    fn absorbed_stats_choose_as_one_pass_would() {
        let xs: Vec<f64> = (0..70_000).map(|i| (i as f64) / 100.0).collect();
        let (mut a, mut b, mut whole) = (NumStats::default(), NumStats::default(), NumStats::default());
        for (i, x) in xs.iter().enumerate() {
            if i % 3 == 0 {
                a.push(*x)
            } else {
                b.push(*x)
            }
            whole.push(*x);
        }
        a.absorb(b);
        assert_eq!(a.choose(), whole.choose());
        let (mut a, mut b) = (NumStats::default(), NumStats::default());
        a.push(1.0);
        b.push(2.5);
        a.absorb(b);
        assert_eq!(a.choose(), Enc::Values { width: 1, values: vec![1.0, 2.5] });
    }

    #[test]
    fn tables_grow_without_moving_codes() {
        let enc = Enc::Values { width: 1, values: vec![1.0, 2.0] };
        let Some(Enc::Values { values, .. }) = grow(&enc, [2.0, 5.0, f64::NAN, 5.0].into_iter()) else { panic!() };
        assert_eq!(values, vec![1.0, 2.0, 5.0]);
        assert!(grow(&enc, (0..300).map(|i| i as f64)).is_none());
    }

    #[test]
    fn layouts_give_values_back_exactly() {
        assert!(matches!(round_trip(&[1.0, 2.0, f64::NAN, 2.0]), Enc::Values { width: 1, .. }));
        let money: Vec<f64> = (0..100_000).map(|i| (i as f64 * 7.0 + 3.0) / 100.0).collect();
        assert!(matches!(round_trip(&money), Enc::Scaled { decimals: 2, .. }));
        let ids: Vec<f64> = (0..70_000).map(|i| 1e9 + i as f64).collect();
        assert!(matches!(round_trip(&ids), Enc::Scaled { decimals: 0, .. }));
        let odd: Vec<f64> = (0..70_000).map(|i| (i as f64).sqrt()).collect();
        assert_eq!(round_trip(&odd), Enc::Plain);
        // A value outside the layout does not fit it.
        let e = Encoder::new(&round_trip(&[1.0, 2.0]));
        assert!(e.num(3.0).is_none());
    }
}
