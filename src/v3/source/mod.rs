//! Connections to the databases Casper reads and falls back to.
//!
//! Every query Casper sends returns only text, doubles and integers (casts
//! are in the SQL), so a driver maps three types. Large results stream.

mod clickhouse;
#[cfg(feature = "duckdb")]
mod duck;
mod mssql;
mod mysql;
#[cfg(feature = "oracle")]
mod oracle;
mod postgres;
mod rest;
mod sqlite;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::dialect::{Dialect, Ty};

/// One value of a result row.
#[derive(Debug, Clone, PartialEq)]
pub enum Val {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
}

impl Val {
    pub fn text(&self) -> Option<String> {
        match self {
            Val::Null => None,
            Val::Int(i) => Some(i.to_string()),
            Val::Float(f) => Some(f.to_string()),
            Val::Text(s) => Some(s.clone()),
        }
    }

    pub fn f64(&self) -> Option<f64> {
        match self {
            Val::Null => None,
            Val::Int(i) => Some(*i as f64),
            Val::Float(f) => Some(*f),
            Val::Text(s) => s.trim().parse().ok(),
        }
    }

    pub fn i64(&self) -> Option<i64> {
        match self {
            Val::Int(i) => Some(*i),
            other => other.f64().map(|x| x as i64),
        }
    }

    pub fn json(&self) -> serde_json::Value {
        match self {
            Val::Null => serde_json::Value::Null,
            Val::Int(i) => (*i).into(),
            Val::Float(f) => serde_json::Number::from_f64(*f).map_or(serde_json::Value::Null, Into::into),
            Val::Text(s) => s.clone().into(),
        }
    }
}

pub type Row = Vec<Val>;

/// An open connection.
pub trait Conn {
    fn dialect(&self) -> Dialect;

    /// Call `f` for every row, without holding the result in memory.
    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String>;

    fn query(&mut self, sql: &str) -> Result<Vec<Row>, String> {
        let mut out = Vec::new();
        self.stream(sql, &mut |r| {
            out.push(r.to_vec());
            Ok(())
        })?;
        Ok(out)
    }
}

/// Where a database is. Secrets go in the environment: `${NAME}` in the url
/// or options is replaced by the variable's value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Db {
    pub dialect: Dialect,
    /// postgres/mysql: a URL; sqlite/duckdb: a path; clickhouse: an HTTP URL;
    /// mssql: an ADO string; oracle: `user/password@//host:port/service`;
    /// snowflake/databricks: the account or workspace URL; bigquery: unused.
    #[serde(default)]
    pub url: String,
    /// snowflake: warehouse, database, schema, role, token, token_type;
    /// bigquery: project, dataset, location, token;
    /// databricks: warehouse_id, catalog, schema, token.
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

impl Db {
    pub fn url(&self) -> Result<String, String> {
        expand(&self.url)
    }

    pub fn opt(&self, key: &str) -> Result<Option<String>, String> {
        self.options.get(key).map(|v| expand(v)).transpose()
    }
}

/// `${NAME}` -> the environment variable's value.
pub fn expand(s: &str) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = s;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let end = rest[i..].find('}').ok_or("unclosed ${ in a connection setting")? + i;
        let name = &rest[i + 2..end];
        out.push_str(&std::env::var(name).map_err(|_| format!("environment variable {name} is not set"))?);
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

pub fn connect(db: &Db) -> Result<Box<dyn Conn>, String> {
    Ok(match db.dialect {
        Dialect::Postgres => Box::new(postgres::Pg::open(db)?),
        Dialect::Mysql => Box::new(mysql::My::open(db)?),
        Dialect::Sqlite => Box::new(sqlite::Lite::open(db)?),
        Dialect::Clickhouse => Box::new(clickhouse::Ch::open(db)?),
        Dialect::Mssql => Box::new(mssql::Ms::open(db)?),
        #[cfg(feature = "oracle")]
        Dialect::Oracle => Box::new(oracle::Ora::open(db)?),
        #[cfg(not(feature = "oracle"))]
        Dialect::Oracle => return Err("Oracle support is not built in (build with --features oracle)".into()),
        Dialect::Snowflake => Box::new(rest::Snowflake::open(db)?),
        Dialect::Bigquery => Box::new(rest::BigQuery::open(db)?),
        Dialect::Databricks => Box::new(rest::Databricks::open(db)?),
        #[cfg(feature = "duckdb")]
        Dialect::Duckdb => Box::new(duck::Duck::open(db)?),
        #[cfg(not(feature = "duckdb"))]
        Dialect::Duckdb => return Err("DuckDB files are not built in (build with --features duckdb)".into()),
    })
}

/// A table's column.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: Ty,
    /// The database's own type name.
    pub raw: String,
}

/// Tables (qualified where not in the default schema) and their columns.
pub fn catalog(conn: &mut dyn Conn) -> Result<BTreeMap<String, Vec<Column>>, String> {
    let d = conn.dialect();
    let sql = match d {
        Dialect::Postgres => "SELECT CAST(table_schema AS TEXT), CAST(table_name AS TEXT), CAST(column_name AS TEXT), \
             CAST(data_type AS TEXT) FROM information_schema.columns \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema') AND table_schema NOT LIKE 'pg_%' \
             ORDER BY table_schema, table_name, ordinal_position"
            .to_string(),
        Dialect::Mysql => "SELECT '', table_name, column_name, data_type FROM information_schema.columns \
             WHERE table_schema = DATABASE() ORDER BY table_name, ordinal_position"
            .into(),
        Dialect::Sqlite => "SELECT '', m.name, p.name, p.type FROM sqlite_master m JOIN pragma_table_info(m.name) p \
             WHERE m.type IN ('table', 'view') AND m.name NOT LIKE 'sqlite_%' ORDER BY m.name, p.cid"
            .into(),
        Dialect::Clickhouse => "SELECT '', table, name, type FROM system.columns \
             WHERE database = currentDatabase() ORDER BY table, position"
            .into(),
        Dialect::Mssql => "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS \
             ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
            .into(),
        Dialect::Oracle => "SELECT '', table_name, column_name, \
             CASE WHEN data_type = 'NUMBER' AND data_scale = 0 THEN 'INTEGER' ELSE data_type END \
             FROM user_tab_columns ORDER BY table_name, column_id"
            .into(),
        Dialect::Snowflake => "SELECT '', table_name, column_name, \
             CASE WHEN data_type = 'NUMBER' AND numeric_scale = 0 THEN 'INTEGER' ELSE data_type END \
             FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA() \
             ORDER BY table_name, ordinal_position"
            .into(),
        Dialect::Bigquery => "SELECT '', table_name, column_name, data_type FROM INFORMATION_SCHEMA.COLUMNS \
             ORDER BY table_name, ordinal_position"
            .into(),
        Dialect::Databricks => "SELECT '', table_name, column_name, data_type FROM information_schema.columns \
             WHERE table_schema = current_schema() ORDER BY table_name, ordinal_position"
            .into(),
        Dialect::Duckdb => "SELECT '', table_name, column_name, data_type FROM information_schema.columns \
             WHERE table_schema = 'main' ORDER BY table_name, ordinal_position"
            .into(),
    };
    let default_schema = |s: &str| s.is_empty() || matches!(s, "public" | "dbo" | "main");
    let mut out: BTreeMap<String, Vec<Column>> = BTreeMap::new();
    for r in conn.query(&sql)? {
        let schema = r[0].text().unwrap_or_default();
        let table = r[1].text().unwrap_or_default();
        if d == Dialect::Mssql && matches!(schema.as_str(), "sys" | "INFORMATION_SCHEMA") {
            continue;
        }
        let name = if default_schema(&schema) { table } else { format!("{schema}.{table}") };
        let raw = r[3].text().unwrap_or_default();
        out.entry(name).or_default().push(Column { name: r[2].text().unwrap_or_default(), ty: Ty::of(&raw), raw });
    }
    Ok(out)
}
