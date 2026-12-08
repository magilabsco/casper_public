//! CSV and JSON into the column store.
//!
//! Parsing: the `csv` crate and `simd-json`. The file is memory-mapped and
//! split at line ends across threads (CSV, JSON lines); each thread writes
//! its own column segments with its own dictionaries, which are then merged.
//! Types come from a sample; a column that later holds something else
//! becomes text. Files that grew are read from where the last ingest ended.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use memmap2::Mmap;
use serde::Serialize;
use simd_json::{BorrowedValue as J, StaticNode};

use super::{ColMeta, Meta, NULL_CODE, SourceMark, col_file, dict_file, fmt_value, parse_time};
use crate::v3::dialect::Ty;
use crate::v3::err;

const SAMPLE: usize = 10_000;

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub table: String,
    pub mode: String,
    pub rows_added: u64,
    pub rows: u64,
    pub columns: usize,
    pub threads: usize,
    pub ms: u64,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Format {
    Csv(u8),
    JsonLines,
    JsonArray,
}

impl Format {
    pub fn name(self) -> &'static str {
        match self {
            Format::Csv(b'\t') => "tsv",
            Format::Csv(_) => "csv",
            Format::JsonLines => "jsonl",
            Format::JsonArray => "json",
        }
    }

    pub fn detect(path: &Path, given: Option<&str>, head: &[u8]) -> Format {
        let ext = given
            .map(String::from)
            .or_else(|| path.extension().map(|e| e.to_string_lossy().to_lowercase()))
            .unwrap_or_default();
        match ext.as_str() {
            "tsv" | "tab" => Format::Csv(b'\t'),
            "jsonl" | "ndjson" => Format::JsonLines,
            "json" => match head.iter().find(|c| !c.is_ascii_whitespace()) {
                Some(b'[') => Format::JsonArray,
                _ => Format::JsonLines,
            },
            _ => Format::Csv(b','),
        }
    }
}

fn hash(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, c| (h ^ *c as u64).wrapping_mul(0x100_0000_01b3))
}

/// Ingest `path` into the table at `dir` (new, or appended to when the file grew).
/// `whole_lines`: leave a last line without a newline for later (a writer may be mid-line).
pub fn ingest(
    path: &Path,
    format: Option<&str>,
    dir: &Path,
    name: &str,
    threads: usize,
    whole_lines: bool,
) -> Result<Report, String> {
    let started = Instant::now();
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let size = file.metadata().map_err(err)?.len() as usize;
    // SAFETY: the source file is read while mapped; appends past the mapped length are ignored.
    let map = if size == 0 { None } else { Some(unsafe { Mmap::map(&file) }.map_err(err)?) };
    let bytes: &[u8] = map.as_deref().unwrap_or(&[]);
    let fmt = Format::detect(path, format, &bytes[..bytes.len().min(4096)]);
    let head = hash(&bytes[..bytes.len().min(4096)]);
    let key = path.to_string_lossy().to_string();
    let mut notes = Vec::new();

    let old = Meta::load(dir).ok();
    let prior = old.as_ref().and_then(|m| m.sources.iter().find(|s| s.path == key).cloned());
    let appendable = matches!(fmt, Format::Csv(_) | Format::JsonLines);
    let (mut meta, start, mode) = match (old, prior) {
        (Some(m), Some(p)) if p.format == fmt.name() && size >= p.offset as usize && appendable => {
            let same_head = p.offset < 4096 || hash(&bytes[..4096.min(bytes.len())]) == p.head;
            if !same_head {
                (None, 0, "full")
            } else if size == p.offset as usize {
                return Ok(Report {
                    table: name.into(),
                    mode: "unchanged".into(),
                    rows_added: 0,
                    rows: m.rows,
                    columns: m.columns.len(),
                    threads: 0,
                    ms: started.elapsed().as_millis() as u64,
                    notes,
                });
            } else {
                (Some(m), p.offset as usize, "append")
            }
        }
        // Another file of the same table.
        (Some(m), None) if appendable && !m.sources.is_empty() => (Some(m), 0, "add"),
        _ => (None, 0, "full"),
    };
    if mode == "full" && meta.is_none() {
        if dir.exists() {
            std::fs::remove_dir_all(dir).map_err(err)?;
        }
        std::fs::create_dir_all(dir).map_err(err)?;
    }

    // Columns, types and where the data starts.
    let (cols, paths, data_start): (Vec<ColMeta>, Vec<Vec<String>>, usize) = match (&meta, fmt) {
        (Some(m), _) => {
            let paths = m.columns.iter().map(|c| c.name.split('.').map(String::from).collect()).collect();
            let mut at = start;
            if let (Format::Csv(delim), 0) = (fmt, start) {
                let mut rdr = csv::ReaderBuilder::new().delimiter(delim).has_headers(false).from_reader(bytes);
                let mut header = csv::StringRecord::new();
                rdr.read_record(&mut header).map_err(|e| format!("csv header: {e}"))?;
                let names: Vec<&str> = header.iter().map(str::trim).collect();
                if names != m.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>() {
                    return Err(format!("{}: its columns differ from table {name}", path.display()));
                }
                at = rdr.position().byte() as usize;
            }
            (m.columns.clone(), paths, at)
        }
        (None, Format::Csv(delim)) => {
            let mut rdr = csv::ReaderBuilder::new().delimiter(delim).has_headers(false).from_reader(bytes);
            let mut header = csv::StringRecord::new();
            if !rdr.read_record(&mut header).map_err(|e| format!("csv header: {e}"))? {
                return Err(format!("{} is empty", path.display()));
            }
            let at = rdr.position().byte() as usize;
            let names: Vec<String> = header.iter().map(|h| h.trim().to_string()).collect();
            let mut samples: Vec<Vec<String>> = vec![Vec::new(); names.len()];
            let mut rec = csv::StringRecord::new();
            for _ in 0..SAMPLE {
                if !rdr.read_record(&mut rec).map_err(|e| format!("csv: {e}"))? {
                    break;
                }
                for (i, f) in rec.iter().enumerate().take(names.len()) {
                    if !f.is_empty() {
                        samples[i].push(f.to_string());
                    }
                }
            }
            let cols = names
                .iter()
                .zip(&samples)
                .map(|(n, s)| ColMeta {
                    name: n.clone(),
                    ty: infer(s.iter().map(String::as_str)),
                    enc: Default::default(),
                })
                .collect();
            (cols, names.iter().map(|n| vec![n.clone()]).collect(), at)
        }
        (None, Format::JsonLines | Format::JsonArray) => {
            let (cols, paths) = json_columns(bytes, fmt)?;
            (cols, paths, 0)
        }
    };
    if cols.is_empty() {
        return Err(format!("{}: no columns found", path.display()));
    }

    // The bytes to read.
    let mut end = bytes.len();
    if whole_lines && fmt != Format::JsonArray {
        end = bytes[..end].iter().rposition(|c| *c == b'\n').map_or(data_start, |i| i + 1).max(data_start);
    }
    let region = &bytes[data_start.min(end)..end];
    let threads = if fmt == Format::JsonArray || region.len() < (1 << 20) { 1 } else { threads.max(1) };
    let parts = split_lines(region, threads);
    let tmp = dir.join("tmp");
    std::fs::create_dir_all(&tmp).map_err(err)?;
    let run = |parts: &[(usize, usize)]| -> Result<Vec<Seg>, String> {
        std::thread::scope(|scope| {
            let handles: Vec<_> = parts
                .iter()
                .enumerate()
                .map(|(t, (a, b))| {
                    let (cols, paths, tmp) = (&cols, &paths, &tmp);
                    let part = &region[*a..*b];
                    scope.spawn(move || -> Result<Seg, String> {
                        let mut seg = Seg::new(tmp, t, cols)?;
                        match fmt {
                            Format::Csv(delim) => seg.csv(part, delim, cols.len())?,
                            Format::JsonLines => seg.json_lines(part, paths)?,
                            Format::JsonArray => seg.json_array(part, paths)?,
                        }
                        seg.flush()?;
                        Ok(seg)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err("an ingest thread panicked".into()))).collect()
        })
    };
    let segs = match run(&parts) {
        Ok(s) => s,
        Err(e) if parts.len() > 1 && e.starts_with("split:") => {
            notes.push("quoted line breaks: read on one thread".into());
            run(&[(0, region.len())])?
        }
        Err(e) => return Err(e),
    };
    let used_threads = segs.len();
    let added: u64 = segs.iter().map(|s| s.rows).sum();

    // Merge segments into the table.
    let mut meta =
        meta.take().unwrap_or(Meta { name: name.into(), rows: 0, columns: cols.clone(), sources: Vec::new() });
    for (i, c) in meta.columns.clone().iter().enumerate() {
        let mut ty = c.ty;
        for s in &segs {
            ty = combine(ty, s.cols[i].ty());
        }
        if ty == Ty::Text && c.ty != Ty::Text && meta.rows > 0 {
            promote_file(&col_file(dir, i), &dict_file(dir, i), c.ty, meta.rows)?;
            notes.push(format!("{} became text", c.name));
        }
        let mut dict: Vec<String> = if ty == Ty::Text && dict_file(dir, i).exists() {
            serde_json::from_slice(&std::fs::read(dict_file(dir, i)).map_err(err)?).map_err(err)?
        } else {
            Vec::new()
        };
        let mut lookup: HashMap<String, u32> = dict.iter().enumerate().map(|(j, s)| (s.clone(), j as u32)).collect();
        let mut out = BufWriter::with_capacity(
            1 << 20,
            OpenOptions::new().create(true).append(true).open(col_file(dir, i)).map_err(err)?,
        );
        for s in &segs {
            s.cols[i].merge_into(ty, &mut out, &mut dict, &mut lookup)?;
        }
        out.flush().map_err(err)?;
        if ty == Ty::Text {
            std::fs::write(dict_file(dir, i), serde_json::to_vec(&dict).map_err(err)?).map_err(err)?;
        }
        meta.columns[i].ty = ty;
    }
    std::fs::remove_dir_all(&tmp).ok();
    meta.rows += added;
    let mark = SourceMark { path: key.clone(), format: fmt.name().into(), offset: end as u64, head, rows: 0 };
    match meta.sources.iter_mut().find(|s| s.path == key) {
        Some(s) => {
            s.offset = mark.offset;
            s.rows += added;
        }
        None => meta.sources.push(SourceMark { rows: added, ..mark }),
    }
    meta.save(dir)?;
    Ok(Report {
        table: name.into(),
        mode: mode.into(),
        rows_added: added,
        rows: meta.rows,
        columns: meta.columns.len(),
        threads: used_threads,
        ms: started.elapsed().as_millis() as u64,
        notes,
    })
}

fn infer<'a>(values: impl Iterator<Item = &'a str>) -> Ty {
    let (mut int, mut num, mut time, mut any) = (true, true, true, false);
    for v in values {
        any = true;
        let v = v.trim();
        if int && v.parse::<i64>().is_err() {
            int = false;
        }
        if num && !int && v.parse::<f64>().is_err() {
            num = false;
        }
        if time && parse_time(v).is_none() {
            time = false;
        }
        if !int && !num && !time {
            return Ty::Text;
        }
    }
    match (any, int, num, time) {
        (false, ..) => Ty::Text,
        (_, true, _, _) => Ty::Int,
        (_, _, true, _) => Ty::Float,
        (_, _, _, true) => Ty::Time,
        _ => Ty::Text,
    }
}

fn combine(a: Ty, b: Ty) -> Ty {
    match (a, b) {
        (x, y) if x == y => x,
        (Ty::Text, _) | (_, Ty::Text) => Ty::Text,
        (Ty::Int | Ty::Float, Ty::Int | Ty::Float) => Ty::Float,
        _ => Ty::Text,
    }
}

/// Byte ranges ending at line ends, about equal in size.
fn split_lines(b: &[u8], parts: usize) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut a = 0;
    for p in 1..=parts {
        if a >= b.len() {
            break;
        }
        let target = if p == parts { b.len() } else { (b.len() * p / parts).max(a) };
        let e = if target >= b.len() {
            b.len()
        } else {
            b[target..].iter().position(|c| *c == b'\n').map_or(b.len(), |i| target + i + 1)
        };
        out.push((a, e));
        a = e;
    }
    if out.is_empty() {
        out.push((0, 0));
    }
    out
}

/// Columns of JSON records from a sample: keys in order of first appearance,
/// objects flattened one level (`a.b`).
fn json_columns(bytes: &[u8], fmt: Format) -> Result<(Vec<ColMeta>, Vec<Vec<String>>), String> {
    let mut order: Vec<Vec<String>> = Vec::new();
    let mut seen: HashMap<Vec<String>, usize> = HashMap::new();
    let mut samples: Vec<Vec<J<'static>>> = Vec::new();
    let mut take = |rec: &J<'_>| {
        if let J::Object(o) = rec {
            for (k, v) in o.iter() {
                let mut add = |path: Vec<String>, v: &J<'_>| {
                    let i = *seen.entry(path.clone()).or_insert_with(|| {
                        order.push(path);
                        samples.push(Vec::new());
                        order.len() - 1
                    });
                    samples[i].push(v.clone().into_static());
                };
                match v {
                    J::Object(inner) => {
                        for (k2, v2) in inner.iter() {
                            add(vec![k.to_string(), k2.to_string()], v2);
                        }
                    }
                    other => add(vec![k.to_string()], other),
                }
            }
        }
    };
    match fmt {
        Format::JsonArray => {
            let mut buf = bytes.to_vec();
            let doc = simd_json::to_borrowed_value(&mut buf).map_err(|e| format!("json: {e}"))?;
            if let J::Array(a) = &doc {
                for r in a.iter().take(SAMPLE) {
                    take(r);
                }
            }
        }
        _ => {
            let mut buf = Vec::new();
            for line in bytes.split(|c| *c == b'\n').filter(|l| !l.iter().all(u8::is_ascii_whitespace)).take(SAMPLE) {
                buf.clear();
                buf.extend_from_slice(line);
                let rec = simd_json::to_borrowed_value(&mut buf).map_err(|e| format!("json line: {e}"))?;
                take(&rec);
            }
        }
    }
    let cols = order
        .iter()
        .zip(&samples)
        .map(|(p, vals)| ColMeta { name: p.join("."), ty: infer_json(vals), enc: Default::default() })
        .collect();
    Ok((cols, order))
}

fn infer_json(vals: &[J<'_>]) -> Ty {
    let mut ty: Option<Ty> = None;
    for v in vals {
        let t = match v {
            J::Static(StaticNode::Null) => continue,
            J::Static(StaticNode::I64(_) | StaticNode::U64(_)) => Ty::Int,
            J::Static(StaticNode::F64(_)) => Ty::Float,
            J::String(s) if parse_time(s).is_some() => Ty::Time,
            _ => Ty::Text,
        };
        ty = Some(match ty {
            None => t,
            Some(x) => combine(x, t),
        });
    }
    ty.unwrap_or(Ty::Text)
}

// ---- segments ------------------------------------------------------------------------

enum SegCol {
    Num { w: BufWriter<File>, path: PathBuf, ty: Ty },
    Text { w: BufWriter<File>, path: PathBuf, lookup: HashMap<String, u32>, dict: Vec<String> },
}

impl SegCol {
    fn ty(&self) -> Ty {
        match self {
            SegCol::Num { ty, .. } => *ty,
            SegCol::Text { .. } => Ty::Text,
        }
    }

    fn push_text(&mut self, v: Option<&str>) -> Result<(), String> {
        let v = v.filter(|s| !s.is_empty());
        if let SegCol::Num { ty, .. } = self {
            let parsed = match (v, *ty) {
                (None, _) => Some(f64::NAN),
                (Some(s), Ty::Time) => parse_time(s),
                (Some(s), Ty::Int) => match s.trim().parse::<i64>() {
                    Ok(i) => Some(i as f64),
                    Err(_) => s.trim().parse::<f64>().ok().inspect(|_| *ty = Ty::Float),
                },
                (Some(s), _) => s.trim().parse::<f64>().ok(),
            };
            match parsed {
                Some(x) => return self.push_num(x),
                None => self.become_text()?,
            }
        }
        let SegCol::Text { w, lookup, dict, .. } = self else { unreachable!() };
        let code = match v {
            None => NULL_CODE,
            Some(s) => match lookup.get(s) {
                Some(c) => *c,
                None => {
                    let c = dict.len() as u32;
                    dict.push(s.to_string());
                    lookup.insert(s.to_string(), c);
                    c
                }
            },
        };
        w.write_all(&code.to_le_bytes()).map_err(err)
    }

    fn push_num(&mut self, x: f64) -> Result<(), String> {
        match self {
            SegCol::Num { w, .. } => w.write_all(&x.to_le_bytes()).map_err(err),
            SegCol::Text { .. } => {
                let s = (!x.is_nan()).then(|| fmt_value(x, Ty::Float));
                self.push_text(s.as_deref())
            }
        }
    }

    fn push_json(&mut self, v: Option<&J<'_>>) -> Result<(), String> {
        match v {
            None | Some(J::Static(StaticNode::Null)) => self.push_text(None),
            Some(J::Static(StaticNode::I64(i))) => self.push_json_num(*i as f64),
            Some(J::Static(StaticNode::U64(u))) => self.push_json_num(*u as f64),
            Some(J::Static(StaticNode::F64(f))) => {
                if let SegCol::Num { ty: t @ Ty::Int, .. } = self {
                    *t = Ty::Float;
                }
                self.push_json_num(*f)
            }
            Some(J::Static(StaticNode::Bool(b))) => {
                if matches!(self, SegCol::Num { .. }) {
                    self.become_text()?;
                }
                self.push_text(Some(if *b { "true" } else { "false" }))
            }
            Some(J::String(s)) => self.push_text(Some(s)),
            Some(other) => {
                if matches!(self, SegCol::Num { .. }) {
                    self.become_text()?;
                }
                self.push_text(Some(&simd_json::to_string(other).unwrap_or_default()))
            }
        }
    }

    fn push_json_num(&mut self, x: f64) -> Result<(), String> {
        if let SegCol::Num { ty: Ty::Time, .. } = self {
            self.become_text()?;
        }
        self.push_num(x)
    }

    /// Numbers so far become text codes.
    fn become_text(&mut self) -> Result<(), String> {
        let SegCol::Num { w, path, ty } = self else { return Ok(()) };
        w.flush().map_err(err)?;
        let raw = std::fs::read(&*path).map_err(err)?;
        let mut lookup = HashMap::new();
        let mut dict = Vec::new();
        let mut codes = Vec::with_capacity(raw.len() / 2);
        for c in raw.as_chunks::<8>().0 {
            let x = f64::from_le_bytes(*c);
            let code = if x.is_nan() {
                NULL_CODE
            } else {
                let s = fmt_value(x, *ty);
                *lookup.entry(s.clone()).or_insert_with(|| {
                    dict.push(s);
                    dict.len() as u32 - 1
                })
            };
            codes.extend_from_slice(&code.to_le_bytes());
        }
        std::fs::write(&*path, &codes).map_err(err)?;
        let f = OpenOptions::new().append(true).open(&*path).map_err(err)?;
        *self = SegCol::Text { w: BufWriter::with_capacity(1 << 18, f), path: path.clone(), lookup, dict };
        Ok(())
    }

    fn merge_into(
        &self,
        ty: Ty,
        out: &mut BufWriter<File>,
        dict: &mut Vec<String>,
        lookup: &mut HashMap<String, u32>,
    ) -> Result<(), String> {
        let mut global = |s: &str| -> u32 {
            match lookup.get(s) {
                Some(c) => *c,
                None => {
                    dict.push(s.to_string());
                    lookup.insert(s.to_string(), dict.len() as u32 - 1);
                    dict.len() as u32 - 1
                }
            }
        };
        match self {
            SegCol::Num { path, ty: own, .. } => {
                let raw = std::fs::read(path).map_err(err)?;
                if ty != Ty::Text {
                    return out.write_all(&raw).map_err(err);
                }
                for c in raw.as_chunks::<8>().0 {
                    let x = f64::from_le_bytes(*c);
                    let code = if x.is_nan() { NULL_CODE } else { global(&fmt_value(x, *own)) };
                    out.write_all(&code.to_le_bytes()).map_err(err)?;
                }
            }
            SegCol::Text { path, dict: local, .. } => {
                let map: Vec<u32> = local.iter().map(|s| global(s)).collect();
                let raw = std::fs::read(path).map_err(err)?;
                for c in raw.as_chunks::<4>().0 {
                    let code = u32::from_le_bytes(*c);
                    let g = if code == NULL_CODE { NULL_CODE } else { map[code as usize] };
                    out.write_all(&g.to_le_bytes()).map_err(err)?;
                }
            }
        }
        Ok(())
    }
}

struct Seg {
    cols: Vec<SegCol>,
    rows: u64,
}

impl Seg {
    fn new(tmp: &Path, t: usize, cols: &[ColMeta]) -> Result<Seg, String> {
        let mut out = Vec::new();
        for (i, c) in cols.iter().enumerate() {
            let path = tmp.join(format!("t{t}_c{i}"));
            let w = BufWriter::with_capacity(1 << 18, File::create(&path).map_err(err)?);
            out.push(match c.ty {
                Ty::Text | Ty::Bool | Ty::Other => SegCol::Text { w, path, lookup: HashMap::new(), dict: Vec::new() },
                ty => SegCol::Num { w, path, ty },
            });
        }
        Ok(Seg { cols: out, rows: 0 })
    }

    fn flush(&mut self) -> Result<(), String> {
        for c in &mut self.cols {
            match c {
                SegCol::Num { w, .. } | SegCol::Text { w, .. } => w.flush().map_err(err)?,
            }
        }
        Ok(())
    }

    fn csv(&mut self, part: &[u8], delim: u8, ncols: usize) -> Result<(), String> {
        let mut rdr = csv::ReaderBuilder::new().delimiter(delim).has_headers(false).flexible(true).from_reader(part);
        let mut rec = csv::ByteRecord::new();
        while rdr.read_byte_record(&mut rec).map_err(|e| format!("split: csv: {e}"))? {
            if rec.len() == 1 && rec[0].is_empty() {
                continue;
            }
            if rec.len() != ncols {
                return Err(format!("split: a row has {} fields, the header {ncols}", rec.len()));
            }
            for (i, c) in self.cols.iter_mut().enumerate() {
                let f = &rec[i];
                let s = match std::str::from_utf8(f) {
                    Ok(s) => std::borrow::Cow::Borrowed(s),
                    Err(_) => String::from_utf8_lossy(f),
                };
                c.push_text(Some(&s))?;
            }
            self.rows += 1;
        }
        Ok(())
    }

    fn record(&mut self, rec: &J<'_>, paths: &[Vec<String>]) -> Result<(), String> {
        let J::Object(o) = rec else { return Ok(()) };
        for (c, p) in self.cols.iter_mut().zip(paths) {
            let v = match p.as_slice() {
                [k] => o.get(k.as_str()),
                [k, k2] => match o.get(k.as_str()) {
                    Some(J::Object(inner)) => inner.get(k2.as_str()),
                    _ => None,
                },
                _ => None,
            };
            c.push_json(v)?;
        }
        self.rows += 1;
        Ok(())
    }

    fn json_lines(&mut self, part: &[u8], paths: &[Vec<String>]) -> Result<(), String> {
        let mut buf = Vec::new();
        for line in part.split(|c| *c == b'\n') {
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            buf.clear();
            buf.extend_from_slice(line);
            let rec = simd_json::to_borrowed_value(&mut buf).map_err(|e| format!("json line: {e}"))?;
            self.record(&rec, paths)?;
        }
        Ok(())
    }

    fn json_array(&mut self, part: &[u8], paths: &[Vec<String>]) -> Result<(), String> {
        let mut buf = part.to_vec();
        let doc = simd_json::to_borrowed_value(&mut buf).map_err(|e| format!("json: {e}"))?;
        let J::Array(items) = &doc else { return Err("json: the file is not an array of records".into()) };
        for r in items.iter() {
            self.record(r, paths)?;
        }
        Ok(())
    }
}

/// A stored numeric column becomes text (codes and a dictionary).
fn promote_file(col: &Path, dict_path: &Path, ty: Ty, rows: u64) -> Result<(), String> {
    let raw = std::fs::read(col).map_err(err)?;
    let mut lookup: HashMap<String, u32> = HashMap::new();
    let mut dict: Vec<String> = Vec::new();
    let mut codes = Vec::with_capacity(rows as usize * 4);
    for c in raw.as_chunks::<8>().0.iter().take(rows as usize) {
        let x = f64::from_le_bytes(*c);
        let code = if x.is_nan() {
            NULL_CODE
        } else {
            let s = fmt_value(x, ty);
            *lookup.entry(s.clone()).or_insert_with(|| {
                dict.push(s);
                dict.len() as u32 - 1
            })
        };
        codes.extend_from_slice(&code.to_le_bytes());
    }
    std::fs::write(col, codes).map_err(err)?;
    std::fs::write(dict_path, serde_json::to_vec(&dict).map_err(err)?).map_err(err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v3::store::Table;

    #[test]
    fn csv_and_json_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let csv_path = dir.path().join("t.csv");
        let mut body = String::from("id,name,amount,opened\n");
        for i in 1..=5000 {
            body.push_str(&format!("{i},\"n{}, x\",{}.5,2024-01-{:02} 10:00:00\n", i % 7, i, 1 + i % 28));
        }
        body.push_str("5001,late,oops,2024-02-01\n");
        std::fs::write(&csv_path, &body).unwrap();
        let r = ingest(&csv_path, None, &dir.path().join("s1"), "t", 4, false).unwrap();
        assert_eq!(r.rows, 5001);
        let t = Table::open(&dir.path().join("s1")).unwrap();
        assert_eq!(t.ty(0), Ty::Int);
        assert_eq!(t.ty(2), Ty::Text, "a non-number makes the column text");
        assert_eq!(t.text(1, 0).as_deref(), Some("n1, x"));
        assert_eq!(t.text(3, 0).as_deref(), Some("2024-01-02 10:00:00"));
        assert_eq!(t.text(2, 5000).as_deref(), Some("oops"));
        // Appending reads only the new bytes.
        let mut f = OpenOptions::new().append(true).open(&csv_path).unwrap();
        f.write_all(b"5002,new,3.25,2024-02-02\n5003,partial").unwrap();
        let r = ingest(&csv_path, None, &dir.path().join("s1"), "t", 4, true).unwrap();
        assert_eq!((r.mode.as_str(), r.rows_added, r.rows), ("append", 1, 5002));

        let jl = dir.path().join("t.jsonl");
        std::fs::write(
            &jl,
            "{\"a\":1,\"b\":{\"c\":\"x\"},\"t\":\"2024-01-01T00:00:00Z\"}\n{\"a\":2.5,\"b\":{\"c\":null}}\n",
        )
        .unwrap();
        let r = ingest(&jl, None, &dir.path().join("s2"), "j", 2, false).unwrap();
        assert_eq!(r.rows, 2);
        let t = Table::open(&dir.path().join("s2")).unwrap();
        assert_eq!(t.col("b.c"), Some(1));
        assert_eq!(t.ty(0), Ty::Float);
        assert_eq!(t.num(0, 1), Some(2.5));
        assert_eq!(t.text(1, 1), None);
        let ja = dir.path().join("t.json");
        std::fs::write(&ja, "[{\"k\":\"a\",\"v\":1},{\"k\":\"b\",\"v\":2}]").unwrap();
        let r = ingest(&ja, None, &dir.path().join("s3"), "a", 2, false).unwrap();
        assert_eq!(r.rows, 2);
    }
}
