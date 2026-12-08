//! Casper v3: connect to a database or files, set up by profiling, answer
//! every request.
//!
//! - [`source`]: connections to Postgres (and Redshift, CockroachDB,
//!   TimescaleDB, Supabase), MySQL/MariaDB, SQLite, ClickHouse, SQL Server,
//!   Oracle, Snowflake, BigQuery, Databricks and DuckDB files.
//! - [`dialect`]: the SQL differences between them.
//! - [`store`]: Casper's own column store for CSV and JSON files.
//! - [`profile`]: reads the source and writes `casper.json` by rule.
//! - [`build`]: the cube from rows streamed out of the source (no engine in between).
//! - [`sqlgen`] / [`store::scan`]: any request answered exactly by the source:
//!   the fallback, and the answer key for self-tests.
//! - [`router`]: one entry point: the cube, the cube plus range edges, the
//!   bitmap search, a record lookup, or the source. Logs misses for learning.
//! - [`bitmap`] (v4): bitmaps over the rows narrow what the cube misses to
//!   the rows that can match; read from the store or the [`mirror`].
//! - [`changes`] (v4): a database's edits and deletes, applied to the cube
//!   as reversible deltas instead of a rebuild.
//! - [`selftest`]: generated requests, cube against source; trusted shapes.
//! - [`learn`]: misses and the database's query history -> what to add to the cube.
//! - [`llm`]: a language model proposes requests from the schema.
//! - [`serve`]: the agent's tool (MCP over stdio).
//! - [`http`]: the same tools over HTTP, plus the admin API for the operator console.

pub mod bitmap;
pub mod build;
pub mod changes;
pub mod cli;
pub mod dialect;
pub mod http;
pub mod learn;
pub mod llm;
pub mod mirror;
pub mod profile;
pub mod request;
pub mod router;
pub mod selftest;
pub mod serve;
pub mod source;
pub mod sqlgen;
pub mod store;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::cube::RangeSpec;
use crate::cube2::Refresh;
use dialect::Ty;
use source::{Column, Db};

pub(crate) fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// One kind of record: a table and the columns that play each role.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KindMap {
    /// The name requests use (`"kind": "trips"`).
    pub name: String,
    pub table: String,
    /// The column requests call `group` (`by: "group"`, `"group": ...`).
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub date: Option<String>,
    /// A numeric, unique, increasing id (id ranges, lookups, incremental
    /// updates). Files without one use `__row`.
    pub id: Option<String>,
}

/// A dimension table whose fields are folded into kinds with the `on` column.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JoinMap {
    pub table: String,
    /// The column in the kind's table.
    pub on: String,
    /// The dimension table's unique column.
    pub key: String,
    pub fields: Vec<String>,
}

impl JoinMap {
    pub fn field_name(&self, field: &str) -> String {
        format!("{}_{}", self.on, field).to_lowercase().replace([' ', '.', '-'], "_")
    }
}

/// Files read into Casper's store: one table from one or more files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileTable {
    pub name: String,
    pub paths: Vec<String>,
    /// csv, tsv, json, jsonl (by extension when absent).
    #[serde(default)]
    pub format: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Source {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<Db>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<FileTable>,
}

fn on() -> bool {
    true
}

/// `casper.json`: everything Casper needs, written by `casper setup`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Where the cube, the file store, logs and self-test results live.
    pub state: String,
    pub source: Source,
    pub kinds: Vec<KindMap>,
    /// Columns of every table used (kinds and joined tables).
    pub tables: BTreeMap<String, Vec<Column>>,
    /// Low-cardinality filter fields (cube dimensions).
    pub filters: Vec<String>,
    /// One mid-cardinality field tracked for distinct counts.
    pub bits: Option<String>,
    pub measures: Vec<String>,
    #[serde(default)]
    pub derived: Vec<String>,
    #[serde(default)]
    pub joins: Vec<JoinMap>,
    #[serde(default)]
    pub ranges: Vec<RangeSpec>,
    /// Filter fields that also get day x group cells (learned).
    #[serde(default)]
    pub extra: Vec<String>,
    pub refresh: Refresh,
    /// The bitmap search: an index over the rows and, for databases, the mirror
    /// (a packed copy of the request columns). Off: neither is built or kept,
    /// and requests the cube cannot answer go to the source.
    #[serde(default = "on")]
    pub bitmap: bool,
    /// What the profiler saw and decided, for people reading the file.
    #[serde(default)]
    pub notes: BTreeMap<String, String>,
}

/// What a request's field name means for one kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Field {
    /// A column of the kind's table.
    Col(String, Ty),
    /// A field of a joined table (join index, column).
    Joined(usize, String, Ty),
    /// `a/b` per record, skipping zero denominators.
    Derived(String, String),
    /// The kind has no such field (values are missing).
    Missing,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        serde_json::from_str(&std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?)
            .map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn save(&self, path: &Path) -> Result<(), String> {
        std::fs::write(path, serde_json::to_string_pretty(self).map_err(err)?).map_err(err)
    }

    pub fn state_dir(&self) -> PathBuf {
        PathBuf::from(&self.state)
    }

    pub fn cube_file(&self) -> PathBuf {
        self.state_dir().join("cube.bin")
    }

    pub fn store_dir(&self, table: &str) -> PathBuf {
        self.state_dir().join("store").join(table.replace(['/', '\\', '.'], "_"))
    }

    pub fn kind(&self, name: &str) -> Option<&KindMap> {
        self.kinds.iter().find(|k| k.name == name)
    }

    pub fn is_files(&self) -> bool {
        self.source.db.is_none()
    }

    pub fn column(&self, table: &str, name: &str) -> Option<&Column> {
        self.tables.get(table)?.iter().find(|c| c.name == name)
    }

    /// Every filter field the cube sees: native filters, joined fields, the bits field.
    pub fn all_filters(&self) -> Vec<String> {
        let mut out = self.filters.clone();
        for j in &self.joins {
            for f in &j.fields {
                let n = j.field_name(f);
                if !out.contains(&n) {
                    out.push(n);
                }
            }
        }
        if let Some(b) = &self.bits
            && !out.contains(b)
        {
            out.push(b.clone());
        }
        out
    }

    /// What `name` means for kind `k`.
    pub fn field(&self, k: &KindMap, name: &str) -> Field {
        if let Some(c) = self.column(&k.table, name) {
            return Field::Col(c.name.clone(), c.ty);
        }
        if k.id.as_deref() == Some(name) && name == store::ROW {
            return Field::Col(name.into(), Ty::Int);
        }
        for (i, j) in self.joins.iter().enumerate() {
            if self.column(&k.table, &j.on).is_none() {
                continue;
            }
            for f in &j.fields {
                if j.field_name(f) == name {
                    let ty = self.column(&j.table, f).map_or(Ty::Text, |c| c.ty);
                    return Field::Joined(i, f.clone(), ty);
                }
            }
        }
        if let Some((a, b)) = name.split_once('/') {
            let (a, b) = (a.trim(), b.trim());
            if self.column(&k.table, a).is_some() && self.column(&k.table, b).is_some() {
                return Field::Derived(a.into(), b.into());
            }
        }
        Field::Missing
    }

    /// The type of the kind's date column.
    pub fn date_ty(&self, k: &KindMap) -> Ty {
        k.date.as_deref().and_then(|d| self.column(&k.table, d)).map_or(Ty::Text, |c| c.ty)
    }

    /// Joins that apply to kind `k` (its table has the `on` column).
    pub fn joins_of(&self, k: &KindMap) -> Vec<(usize, &JoinMap)> {
        self.joins.iter().enumerate().filter(|(_, j)| self.column(&k.table, &j.on).is_some()).collect()
    }
}
