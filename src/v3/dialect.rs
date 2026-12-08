//! SQL for each database: quoting, casts, days, literals, limits.
//!
//! Casper writes all SQL through this module, so every query it sends to a
//! source differs only where the databases differ.

use serde::{Deserialize, Serialize};

/// A database family. Wire-compatible databases share one: Redshift,
/// CockroachDB, TimescaleDB and Supabase speak Postgres; MariaDB speaks MySQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Dialect {
    #[serde(alias = "postgresql", alias = "redshift", alias = "cockroachdb", alias = "timescaledb", alias = "supabase")]
    Postgres,
    #[serde(alias = "mariadb")]
    Mysql,
    Sqlite,
    Clickhouse,
    #[serde(alias = "sqlserver", alias = "azuresql")]
    Mssql,
    Oracle,
    Snowflake,
    Bigquery,
    #[serde(alias = "spark")]
    Databricks,
    Duckdb,
}

/// What a column holds, as far as Casper cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ty {
    Int,
    Float,
    Text,
    Time,
    Bool,
    Other,
}

impl Ty {
    /// From a database's type name.
    pub fn of(name: &str) -> Ty {
        let t = name.to_lowercase();
        let has = |w: &str| t.contains(w);
        if has("bool") || t == "bit" {
            Ty::Bool
        } else if has("date") || has("time") {
            Ty::Time
        } else if has("int") || has("serial") || t == "long" {
            Ty::Int
        } else if has("float")
            || has("double")
            || has("real")
            || has("numeric")
            || has("decimal")
            || has("number")
            || has("money")
        {
            Ty::Float
        } else if has("char")
            || has("text")
            || has("string")
            || has("enum")
            || has("uuid")
            || has("clob")
            || t == "name"
        {
            Ty::Text
        } else {
            Ty::Other
        }
    }

    pub fn numeric(self) -> bool {
        matches!(self, Ty::Int | Ty::Float)
    }
}

impl Dialect {
    pub fn name(self) -> &'static str {
        match self {
            Dialect::Postgres => "postgres",
            Dialect::Mysql => "mysql",
            Dialect::Sqlite => "sqlite",
            Dialect::Clickhouse => "clickhouse",
            Dialect::Mssql => "mssql",
            Dialect::Oracle => "oracle",
            Dialect::Snowflake => "snowflake",
            Dialect::Bigquery => "bigquery",
            Dialect::Databricks => "databricks",
            Dialect::Duckdb => "duckdb",
        }
    }

    /// A quoted identifier.
    pub fn q(self, ident: &str) -> String {
        match self {
            Dialect::Mysql | Dialect::Clickhouse | Dialect::Bigquery | Dialect::Databricks => {
                format!("`{}`", ident.replace('`', "``"))
            }
            Dialect::Mssql => format!("[{}]", ident.replace(']', "]]")),
            _ => format!("\"{}\"", ident.replace('"', "\"\"")),
        }
    }

    /// A possibly qualified table name (`schema.table`), each part quoted.
    pub fn table(self, name: &str) -> String {
        if self == Dialect::Bigquery {
            return format!("`{}`", name.replace('`', ""));
        }
        name.split('.').map(|p| self.q(p)).collect::<Vec<_>>().join(".")
    }

    pub fn text(self, e: &str) -> String {
        match self {
            Dialect::Postgres | Dialect::Sqlite => format!("CAST({e} AS TEXT)"),
            Dialect::Mysql => format!("CAST({e} AS CHAR)"),
            Dialect::Clickhouse => format!("toString({e})"),
            Dialect::Mssql => format!("CAST({e} AS NVARCHAR(4000))"),
            Dialect::Oracle => format!("TO_CHAR({e})"),
            Dialect::Snowflake => format!("TO_VARCHAR({e})"),
            Dialect::Bigquery | Dialect::Databricks => format!("CAST({e} AS STRING)"),
            Dialect::Duckdb => format!("CAST({e} AS VARCHAR)"),
        }
    }

    pub fn real(self, e: &str) -> String {
        match self {
            Dialect::Postgres => format!("CAST({e} AS DOUBLE PRECISION)"),
            Dialect::Sqlite => format!("CAST({e} AS REAL)"),
            Dialect::Clickhouse => format!("toFloat64({e})"),
            Dialect::Mssql => format!("CAST({e} AS FLOAT)"),
            Dialect::Oracle => format!("CAST({e} AS BINARY_DOUBLE)"),
            Dialect::Bigquery => format!("CAST({e} AS FLOAT64)"),
            _ => format!("CAST({e} AS DOUBLE)"),
        }
    }

    pub fn int(self, e: &str) -> String {
        match self {
            Dialect::Clickhouse => format!("toInt64({e})"),
            Dialect::Mysql => format!("CAST({e} AS SIGNED)"),
            Dialect::Oracle => format!("CAST({e} AS NUMBER(19))"),
            Dialect::Bigquery => format!("CAST({e} AS INT64)"),
            Dialect::Sqlite => format!("CAST({e} AS INTEGER)"),
            _ => format!("CAST({e} AS BIGINT)"),
        }
    }

    /// The day (`YYYY-MM-DD`) of a date, timestamp or ISO text column.
    pub fn day(self, e: &str, ty: Ty) -> String {
        if ty != Ty::Time {
            return match self {
                Dialect::Mssql => format!("SUBSTRING({}, 1, 10)", self.text(e)),
                Dialect::Clickhouse => format!("substring({}, 1, 10)", self.text(e)),
                _ => format!("SUBSTR({}, 1, 10)", self.text(e)),
            };
        }
        match self {
            Dialect::Postgres | Dialect::Oracle => format!("TO_CHAR({e}, 'YYYY-MM-DD')"),
            Dialect::Mysql => format!("DATE_FORMAT({e}, '%Y-%m-%d')"),
            Dialect::Sqlite => format!("SUBSTR(CAST({e} AS TEXT), 1, 10)"),
            Dialect::Clickhouse => format!("toString(toDate({e}))"),
            Dialect::Mssql => format!("CONVERT(VARCHAR(10), {e}, 23)"),
            Dialect::Snowflake => format!("TO_VARCHAR({e}, 'YYYY-MM-DD')"),
            Dialect::Bigquery => format!("FORMAT_DATE('%Y-%m-%d', DATE({e}))"),
            Dialect::Databricks => format!("DATE_FORMAT({e}, 'yyyy-MM-dd')"),
            Dialect::Duckdb => format!("STRFTIME({e}, '%Y-%m-%d')"),
        }
    }

    pub fn string(self, s: &str) -> String {
        match self {
            Dialect::Bigquery | Dialect::Databricks => {
                format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            Dialect::Mysql | Dialect::Clickhouse => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''")),
            Dialect::Mssql => format!("N'{}'", s.replace('\'', "''")),
            _ => format!("'{}'", s.replace('\'', "''")),
        }
    }

    /// A literal for midnight of `day` (`YYYY-MM-DD`), comparable with the
    /// date column (of type `ty`).
    pub fn day_literal(self, day: &str, ty: Ty) -> String {
        if ty != Ty::Time {
            return self.string(day);
        }
        match self {
            Dialect::Oracle => format!("TIMESTAMP '{day} 00:00:00'"),
            Dialect::Mssql => format!("'{day}T00:00:00'"),
            _ => self.string(day),
        }
    }

    pub fn number(self, x: f64) -> String {
        if x.fract() == 0.0 && x.abs() < 9e15 { format!("{}", x as i64) } else { format!("{x:?}") }
    }
}

/// One `SELECT`, rendered for a dialect (limits and offsets differ most).
#[derive(Debug, Clone, Default)]
pub struct Select {
    pub cols: Vec<String>,
    pub from: String,
    pub wh: Vec<String>,
    pub group: Vec<String>,
    /// Output column positions (1-based) and direction, e.g. `"2 DESC"`.
    pub order: Vec<String>,
    pub limit: Option<u64>,
    pub offset: u64,
}

impl Select {
    pub fn render(&self, d: Dialect) -> String {
        let mut s = String::from("SELECT ");
        if d == Dialect::Mssql
            && self.offset == 0
            && self.order.is_empty()
            && let Some(n) = self.limit
        {
            s.push_str(&format!("TOP {n} "));
        }
        s.push_str(&self.cols.join(", "));
        s.push_str(" FROM ");
        s.push_str(&self.from);
        if !self.wh.is_empty() {
            s.push_str(" WHERE ");
            s.push_str(&self.wh.iter().map(|w| format!("({w})")).collect::<Vec<_>>().join(" AND "));
        }
        if !self.group.is_empty() {
            s.push_str(" GROUP BY ");
            s.push_str(&self.group.join(", "));
        }
        let ordered = !self.order.is_empty();
        if ordered {
            // Positions are standard except where an expression is needed.
            let order: Vec<String> = self
                .order
                .iter()
                .map(|o| {
                    let (pos, dir) = o.split_once(' ').unwrap_or((o, ""));
                    match (d, pos.parse::<usize>()) {
                        (Dialect::Mssql | Dialect::Oracle, Ok(i)) if !self.group.is_empty() => {
                            format!("{} {dir}", strip_alias(&self.cols[i - 1])).trim_end().to_string()
                        }
                        _ => o.clone(),
                    }
                })
                .collect();
            s.push_str(" ORDER BY ");
            s.push_str(&order.join(", "));
        }
        match (d, self.limit) {
            (Dialect::Mssql, Some(n)) if ordered || self.offset > 0 => {
                if !ordered {
                    s.push_str(" ORDER BY (SELECT NULL)");
                }
                s.push_str(&format!(" OFFSET {} ROWS FETCH NEXT {n} ROWS ONLY", self.offset));
            }
            (Dialect::Mssql, _) => {}
            (Dialect::Oracle, Some(n)) => {
                if self.offset > 0 {
                    s.push_str(&format!(" OFFSET {} ROWS", self.offset));
                }
                s.push_str(&format!(" FETCH FIRST {n} ROWS ONLY"));
            }
            (_, Some(n)) => {
                s.push_str(&format!(" LIMIT {n}"));
                if self.offset > 0 {
                    s.push_str(&format!(" OFFSET {}", self.offset));
                }
            }
            _ => {}
        }
        s
    }
}

fn strip_alias(col: &str) -> &str {
    match col.rfind(" AS ") {
        Some(i) => &col[..i],
        None => col,
    }
}

/// The day after `until` read as a prefix: `2024` -> `2025-01-01`,
/// `2024-03` -> `2024-04-01`, `2024-03-31` -> `2024-04-01`.
pub fn after_prefix(until: &str) -> Option<String> {
    let parts: Vec<&str> = until.split('-').collect();
    let y: i32 = parts.first()?.parse().ok()?;
    match parts.len() {
        1 => Some(format!("{:04}-01-01", y + 1)),
        2 => {
            let m: u32 = parts[1].parse().ok()?;
            Some(if m >= 12 { format!("{:04}-01-01", y + 1) } else { format!("{y:04}-{:02}-01", m + 1) })
        }
        _ => {
            let (m, d): (u32, u32) = (parts[1].parse().ok()?, parts[2].get(..2)?.parse().ok()?);
            let days = crate::v3::store::days_from_civil(y, m, d) + 1;
            let (y, m, d) = crate::v3::store::civil_from_days(days);
            Some(format!("{y:04}-{m:02}-{d:02}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits() {
        let s = Select {
            cols: vec!["a".into(), "COUNT(*) AS n".into()],
            from: "t".into(),
            group: vec!["a".into()],
            order: vec!["2 DESC".into(), "1".into()],
            limit: Some(5),
            ..Default::default()
        };
        assert_eq!(s.render(Dialect::Postgres), "SELECT a, COUNT(*) AS n FROM t GROUP BY a ORDER BY 2 DESC, 1 LIMIT 5");
        assert_eq!(
            s.render(Dialect::Mssql),
            "SELECT a, COUNT(*) AS n FROM t GROUP BY a ORDER BY COUNT(*) DESC, a OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
        );
        assert!(s.render(Dialect::Oracle).ends_with("FETCH FIRST 5 ROWS ONLY"));
        let t = Select { cols: vec!["x".into()], from: "t".into(), limit: Some(3), ..Default::default() };
        assert_eq!(t.render(Dialect::Mssql), "SELECT TOP 3 x FROM t");
    }

    #[test]
    fn prefixes() {
        assert_eq!(after_prefix("2024").as_deref(), Some("2025-01-01"));
        assert_eq!(after_prefix("2024-12").as_deref(), Some("2025-01-01"));
        assert_eq!(after_prefix("2024-02-29").as_deref(), Some("2024-03-01"));
        assert_eq!(after_prefix("2023-12-31").as_deref(), Some("2024-01-01"));
    }

    #[test]
    fn types() {
        assert_eq!(Ty::of("timestamp without time zone"), Ty::Time);
        assert_eq!(Ty::of("bigint"), Ty::Int);
        assert_eq!(Ty::of("NUMBER"), Ty::Float);
        assert_eq!(Ty::of("character varying"), Ty::Text);
        assert_eq!(Ty::of("Nullable(Float64)"), Ty::Float);
        assert_eq!(Ty::of("LowCardinality(String)"), Ty::Text);
    }
}
