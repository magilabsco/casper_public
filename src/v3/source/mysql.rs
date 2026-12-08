//! MySQL and MariaDB.

use mysql::prelude::Queryable;
use mysql::{Opts, Value};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct My {
    conn: mysql::Conn,
}

impl My {
    pub fn open(db: &Db) -> Result<My, String> {
        let opts = Opts::from_url(&db.url()?).map_err(|e| format!("mysql url: {e}"))?;
        Ok(My { conn: mysql::Conn::new(opts).map_err(|e| format!("mysql: {e}"))? })
    }
}

fn val(v: Value) -> Val {
    match v {
        Value::NULL => Val::Null,
        Value::Bytes(b) => Val::Text(String::from_utf8_lossy(&b).into_owned()),
        Value::Int(i) => Val::Int(i),
        Value::UInt(u) => Val::Int(u as i64),
        Value::Float(f) => Val::Float(f as f64),
        Value::Double(f) => Val::Float(f),
        Value::Date(y, mo, d, h, mi, s, us) => {
            Val::Text(format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}"))
        }
        Value::Time(neg, d, h, mi, s, _) => {
            Val::Text(format!("{}{:02}:{mi:02}:{s:02}", if neg { "-" } else { "" }, d * 24 + h as u32))
        }
    }
}

impl Conn for My {
    fn dialect(&self) -> Dialect {
        Dialect::Mysql
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let result = self.conn.query_iter(sql).map_err(|e| format!("mysql: {e}"))?;
        let mut out = Vec::new();
        for row in result {
            let row = row.map_err(|e| format!("mysql: {e}"))?;
            out.clear();
            out.extend(row.unwrap().into_iter().map(val));
            f(&out)?;
        }
        Ok(())
    }
}
