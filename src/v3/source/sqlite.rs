//! SQLite files (opened read-only).

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct Lite {
    conn: Connection,
}

impl Lite {
    pub fn open(db: &Db) -> Result<Lite, String> {
        let path = db.url()?;
        let conn =
            Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
                .map_err(|e| format!("sqlite {path}: {e}"))?;
        conn.busy_timeout(std::time::Duration::from_secs(10)).map_err(|e| format!("sqlite: {e}"))?;
        Ok(Lite { conn })
    }
}

impl Conn for Lite {
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut stmt = self.conn.prepare(sql).map_err(|e| format!("sqlite: {e}"))?;
        let n = stmt.column_count();
        let mut rows = stmt.query([]).map_err(|e| format!("sqlite: {e}"))?;
        let mut out = Vec::with_capacity(n);
        while let Some(r) = rows.next().map_err(|e| format!("sqlite: {e}"))? {
            out.clear();
            for i in 0..n {
                out.push(match r.get_ref(i).map_err(|e| format!("sqlite: {e}"))? {
                    ValueRef::Null => Val::Null,
                    ValueRef::Integer(i) => Val::Int(i),
                    ValueRef::Real(x) => Val::Float(x),
                    ValueRef::Text(t) => Val::Text(String::from_utf8_lossy(t).into_owned()),
                    ValueRef::Blob(_) => Val::Null,
                });
            }
            f(&out)?;
        }
        Ok(())
    }
}
