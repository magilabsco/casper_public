//! Postgres and databases that speak its protocol (Redshift, CockroachDB,
//! TimescaleDB, Supabase). TLS is used when the server offers it.

use postgres::types::{ToSql, Type};
use postgres::{Client, fallible_iterator::FallibleIterator};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;
use crate::v3::err;

pub struct Pg {
    client: Client,
}

impl Pg {
    pub fn open(db: &Db) -> Result<Pg, String> {
        let tls = native_tls::TlsConnector::builder()
            .danger_accept_invalid_certs(db.opt("accept_invalid_certs")?.as_deref() == Some("true"))
            .build()
            .map_err(err)?;
        let client = Client::connect(&db.url()?, postgres_native_tls::MakeTlsConnector::new(tls))
            .map_err(|e| format!("postgres: {e}"))?;
        Ok(Pg { client })
    }
}

impl Conn for Pg {
    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut rows =
            self.client.query_raw(sql, std::iter::empty::<&dyn ToSql>()).map_err(|e| format!("postgres: {e}"))?;
        let mut out: Vec<Val> = Vec::new();
        while let Some(row) = rows.next().map_err(|e| format!("postgres: {e}"))? {
            out.clear();
            for (i, c) in row.columns().iter().enumerate() {
                let t = c.type_();
                let v = if *t == Type::INT8 {
                    row.try_get::<_, Option<i64>>(i).map_err(err)?.map(Val::Int)
                } else if *t == Type::INT4 {
                    row.try_get::<_, Option<i32>>(i).map_err(err)?.map(|x| Val::Int(x as i64))
                } else if *t == Type::INT2 {
                    row.try_get::<_, Option<i16>>(i).map_err(err)?.map(|x| Val::Int(x as i64))
                } else if *t == Type::FLOAT8 {
                    row.try_get::<_, Option<f64>>(i).map_err(err)?.map(Val::Float)
                } else if *t == Type::FLOAT4 {
                    row.try_get::<_, Option<f32>>(i).map_err(err)?.map(|x| Val::Float(x as f64))
                } else if *t == Type::BOOL {
                    row.try_get::<_, Option<bool>>(i).map_err(err)?.map(|x| Val::Text(x.to_string()))
                } else {
                    row.try_get::<_, Option<String>>(i)
                        .map_err(|e| format!("postgres: column {} ({t}): {e}; cast it to text", c.name()))?
                        .map(Val::Text)
                };
                out.push(v.unwrap_or(Val::Null));
            }
            f(&out)?;
        }
        Ok(())
    }
}
