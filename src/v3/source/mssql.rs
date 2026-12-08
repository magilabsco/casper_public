//! SQL Server and Azure SQL (TDS), driven on a small single-thread runtime.

use futures_util::TryStreamExt;
use tiberius::{Client, ColumnData, Config};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct Ms {
    rt: Runtime,
    client: Client<Compat<TcpStream>>,
}

impl Ms {
    pub fn open(db: &Db) -> Result<Ms, String> {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
        let config = Config::from_ado_string(&db.url()?).map_err(|e| format!("mssql: {e}"))?;
        let client = rt.block_on(async {
            let tcp = TcpStream::connect(config.get_addr()).await.map_err(|e| format!("mssql: {e}"))?;
            tcp.set_nodelay(true).map_err(|e| e.to_string())?;
            Client::connect(config, tcp.compat_write()).await.map_err(|e| format!("mssql: {e}"))
        })?;
        Ok(Ms { rt, client })
    }
}

fn val(c: ColumnData<'static>) -> Val {
    match c {
        ColumnData::U8(v) => v.map_or(Val::Null, |x| Val::Int(x as i64)),
        ColumnData::I16(v) => v.map_or(Val::Null, |x| Val::Int(x as i64)),
        ColumnData::I32(v) => v.map_or(Val::Null, |x| Val::Int(x as i64)),
        ColumnData::I64(v) => v.map_or(Val::Null, Val::Int),
        ColumnData::F32(v) => v.map_or(Val::Null, |x| Val::Float(x as f64)),
        ColumnData::F64(v) => v.map_or(Val::Null, Val::Float),
        ColumnData::Bit(v) => v.map_or(Val::Null, |x| Val::Text(x.to_string())),
        ColumnData::String(v) => v.map_or(Val::Null, |x| Val::Text(x.into_owned())),
        ColumnData::Numeric(v) => v.map_or(Val::Null, |x| Val::Float(f64::from(x))),
        ColumnData::Guid(v) => v.map_or(Val::Null, |x| Val::Text(x.to_string())),
        _ => Val::Null,
    }
}

impl Conn for Ms {
    fn dialect(&self) -> Dialect {
        Dialect::Mssql
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let Ms { rt, client } = self;
        rt.block_on(async {
            let mut rows = client.simple_query(sql).await.map_err(|e| format!("mssql: {e}"))?.into_row_stream();
            let mut out = Vec::new();
            while let Some(row) = rows.try_next().await.map_err(|e| format!("mssql: {e}"))? {
                out.clear();
                out.extend(row.into_iter().map(val));
                f(&out)?;
            }
            Ok(())
        })
    }
}
