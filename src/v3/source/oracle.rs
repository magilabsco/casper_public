//! Oracle (needs Oracle Instant Client at run time).

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct Ora {
    conn: oracle::Connection,
}

impl Ora {
    /// `url`: `user/password@//host:port/service`.
    pub fn open(db: &Db) -> Result<Ora, String> {
        let url = db.url()?;
        let (cred, target) = url.split_once('@').ok_or("oracle: url is user/password@//host:port/service")?;
        let (user, password) = cred.split_once('/').ok_or("oracle: url is user/password@//host:port/service")?;
        Ok(Ora { conn: oracle::Connection::connect(user, password, target).map_err(|e| format!("oracle: {e}"))? })
    }
}

impl Conn for Ora {
    fn dialect(&self) -> Dialect {
        Dialect::Oracle
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let rows = self.conn.query(sql, &[]).map_err(|e| format!("oracle: {e}"))?;
        let mut out = Vec::new();
        for row in rows {
            let row = row.map_err(|e| format!("oracle: {e}"))?;
            out.clear();
            for i in 0..row.sql_values().len() {
                let v: Option<String> = row.get(i).map_err(|e| format!("oracle: {e}"))?;
                out.push(v.map_or(Val::Null, Val::Text));
            }
            f(&out)?;
        }
        Ok(())
    }
}
