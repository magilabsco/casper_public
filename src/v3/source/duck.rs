//! DuckDB database files as a source (opened read-only).

use duckdb::types::ValueRef;
use duckdb::{AccessMode, Config, Connection};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct Duck {
    conn: Connection,
}

impl Duck {
    pub fn open(db: &Db) -> Result<Duck, String> {
        let path = db.url()?;
        let config = Config::default().access_mode(AccessMode::ReadOnly).map_err(|e| e.to_string())?;
        Ok(Duck { conn: Connection::open_with_flags(&path, config).map_err(|e| format!("duckdb {path}: {e}"))? })
    }
}

impl Conn for Duck {
    fn dialect(&self) -> Dialect {
        Dialect::Duckdb
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut stmt = self.conn.prepare(sql).map_err(|e| format!("duckdb: {e}"))?;
        let mut rows = stmt.query([]).map_err(|e| format!("duckdb: {e}"))?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(|e| format!("duckdb: {e}"))? {
            out.clear();
            let n = r.as_ref().column_count();
            for i in 0..n {
                out.push(match r.get_ref(i).map_err(|e| format!("duckdb: {e}"))? {
                    ValueRef::Null => Val::Null,
                    ValueRef::BigInt(x) => Val::Int(x),
                    ValueRef::Int(x) => Val::Int(x as i64),
                    ValueRef::SmallInt(x) => Val::Int(x as i64),
                    ValueRef::TinyInt(x) => Val::Int(x as i64),
                    ValueRef::UBigInt(x) => Val::Int(x as i64),
                    ValueRef::UInt(x) => Val::Int(x as i64),
                    ValueRef::HugeInt(x) => Val::Int(x as i64),
                    ValueRef::Double(x) => Val::Float(x),
                    ValueRef::Float(x) => Val::Float(x as f64),
                    ValueRef::Text(t) => Val::Text(String::from_utf8_lossy(t).into_owned()),
                    ValueRef::Boolean(b) => Val::Text(b.to_string()),
                    _ => Val::Null,
                });
            }
            f(&out)?;
        }
        Ok(())
    }
}
