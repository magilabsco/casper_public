//! Edits and deletes in a database source (v4).
//!
//! `casper track` adds a change log to the database: statement-level
//! triggers write the old version of every updated or deleted row (`-`) and
//! the new version of every updated row (`+`) to `casper_changes`, one
//! INSERT per statement. `casper update` reads the entries after the
//! cube's `change_seq` and takes the old versions out of the cube's cells
//! and puts the new ones in (counts and sums reverse exactly; see
//! `Cell::subtract`), and changes the mirror's rows in place. Inserts still
//! come from the id watermark; a TRUNCATE means a full build.
//!
//! Postgres for now (other databases: logical decoding or CDC streams).

use super::dialect::Dialect;
use super::source::{self, Conn};
use super::{Config, KindMap};

pub const TABLE: &str = "casper_changes";

fn exec(conn: &mut dyn Conn, sql: &str) -> Result<(), String> {
    conn.stream(sql, &mut |_| Ok(()))
}

fn postgres(cfg: &Config) -> Result<Box<dyn Conn>, String> {
    let db = cfg.source.db.as_ref().ok_or("change tracking is for databases (files are re-read when rewritten)")?;
    if db.dialect != Dialect::Postgres {
        return Err(format!("change tracking is not available for {} yet", db.dialect.name()));
    }
    source::connect(db)
}

/// Install the change log and triggers on every kind's table.
pub fn track(cfg: &Config) -> Result<Vec<String>, String> {
    let mut conn = postgres(cfg)?;
    let c = conn.as_mut();
    exec(
        c,
        &format!(
            "CREATE TABLE IF NOT EXISTS {TABLE} (seq bigserial PRIMARY KEY, tbl text NOT NULL, op \"char\" NOT NULL, row jsonb NOT NULL)"
        ),
    )?;
    exec(
        c,
        &format!(
            "CREATE OR REPLACE FUNCTION casper_capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'TRUNCATE' THEN
    INSERT INTO {TABLE}(tbl, op, row) VALUES (TG_TABLE_NAME, 'T', '{{}}'::jsonb);
    RETURN NULL;
  END IF;
  INSERT INTO {TABLE}(tbl, op, row) SELECT TG_TABLE_NAME, '-', to_jsonb(o) FROM casper_old o;
  IF TG_OP = 'UPDATE' THEN
    INSERT INTO {TABLE}(tbl, op, row) SELECT TG_TABLE_NAME, '+', to_jsonb(n) FROM casper_new n;
  END IF;
  RETURN NULL;
END $$"
        ),
    )?;
    let mut done = Vec::new();
    for k in &cfg.kinds {
        let t = Dialect::Postgres.table(&k.table);
        let name = k.table.replace(['.', '"'], "_");
        for sql in [
            format!("DROP TRIGGER IF EXISTS casper_upd_{name} ON {t}"),
            format!(
                "CREATE TRIGGER casper_upd_{name} AFTER UPDATE ON {t} REFERENCING OLD TABLE AS casper_old NEW TABLE AS casper_new FOR EACH STATEMENT EXECUTE FUNCTION casper_capture()"
            ),
            format!("DROP TRIGGER IF EXISTS casper_del_{name} ON {t}"),
            format!(
                "CREATE TRIGGER casper_del_{name} AFTER DELETE ON {t} REFERENCING OLD TABLE AS casper_old FOR EACH STATEMENT EXECUTE FUNCTION casper_capture()"
            ),
            format!("DROP TRIGGER IF EXISTS casper_trunc_{name} ON {t}"),
            format!(
                "CREATE TRIGGER casper_trunc_{name} AFTER TRUNCATE ON {t} FOR EACH STATEMENT EXECUTE FUNCTION casper_capture()"
            ),
        ] {
            exec(c, &sql)?;
        }
        done.push(k.table.clone());
    }
    Ok(done)
}

/// The newest change-log entry, or None when the database has no change log.
pub fn last_seq(cfg: &Config) -> Result<Option<u64>, String> {
    let Some(db) = cfg.source.db.as_ref() else { return Ok(None) };
    if db.dialect != Dialect::Postgres {
        return Ok(None);
    }
    let mut conn = source::connect(db)?;
    let has = conn.query(&format!("SELECT CASE WHEN to_regclass('{TABLE}') IS NULL THEN 0 ELSE 1 END"))?;
    if has.first().and_then(|r| r[0].i64()) != Some(1) {
        return Ok(None);
    }
    let rows = conn.query(&format!("SELECT COALESCE(MAX(seq), 0) FROM {TABLE}"))?;
    Ok(rows.first().and_then(|r| r[0].i64()).map(|x| x as u64))
}

/// Whether a table was truncated between two log positions.
pub fn truncated(cfg: &Config, after: u64, upto: u64) -> Result<bool, String> {
    let mut conn = postgres(cfg)?;
    let rows =
        conn.query(&format!("SELECT COUNT(*) FROM {TABLE} WHERE op = 'T' AND seq > {after} AND seq <= {upto}"))?;
    Ok(rows.first().and_then(|r| r[0].i64()).unwrap_or(0) > 0)
}

/// The logged row versions of a kind's table between two positions, as rows
/// of the table (plus `casper_seq` and `casper_op`): the cube build's query
/// reads them in place of the table.
pub fn rows_subquery(k: &KindMap, after: u64, upto: u64) -> String {
    let t = Dialect::Postgres.table(&k.table);
    // Triggers log the table's own name (TG_TABLE_NAME), without its schema.
    let lit = k.table.rsplit('.').next().unwrap_or(&k.table).replace('\'', "''");
    format!(
        "SELECT c.seq AS casper_seq, c.op::text AS casper_op, r.* FROM {TABLE} c CROSS JOIN LATERAL jsonb_populate_record(NULL::{t}, c.row) r \
         WHERE c.tbl = '{lit}' AND c.op IN ('-', '+') AND c.seq > {after} AND c.seq <= {upto}"
    )
}
