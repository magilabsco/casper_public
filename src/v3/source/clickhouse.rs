//! ClickHouse over its HTTP interface, rows streamed as tab-separated text.

use std::io::BufRead;

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

pub struct Ch {
    url: String,
    user: Option<String>,
    password: Option<String>,
    agent: ureq::Agent,
}

impl Ch {
    pub fn open(db: &Db) -> Result<Ch, String> {
        let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).build().into();
        let mut ch = Ch { url: db.url()?, user: db.opt("user")?, password: db.opt("password")?, agent };
        if ch.url.is_empty() {
            ch.url = "http://localhost:8123/".into();
        }
        ch.query("SELECT 1")?;
        Ok(ch)
    }
}

/// TSV escapes: `\N` is null; `\t`, `\n`, `\\` and friends are characters.
fn field(s: &str) -> Val {
    if s == "\\N" {
        return Val::Null;
    }
    if !s.contains('\\') {
        return Val::Text(s.to_string());
    }
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('0') => out.push('\0'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some(o) => out.push(o),
            None => {}
        }
    }
    Val::Text(out)
}

impl Conn for Ch {
    fn dialect(&self) -> Dialect {
        Dialect::Clickhouse
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut req = self.agent.post(&self.url);
        if let Some(u) = &self.user {
            req = req.header("X-ClickHouse-User", u);
        }
        if let Some(p) = &self.password {
            req = req.header("X-ClickHouse-Key", p);
        }
        let resp = req.send(format!("{sql} FORMAT TabSeparated")).map_err(|e| format!("clickhouse: {e}"))?;
        let status = resp.status();
        let mut body = resp.into_body();
        if !status.is_success() {
            let text = body.read_to_string().unwrap_or_default();
            return Err(format!("clickhouse: {}", text.trim()));
        }
        let reader = std::io::BufReader::with_capacity(1 << 20, body.into_reader());
        let mut out = Vec::new();
        for line in reader.lines() {
            let line = line.map_err(|e| format!("clickhouse: {e}"))?;
            out.clear();
            out.extend(line.split('\t').map(field));
            f(&out)?;
        }
        Ok(())
    }
}
