//! Cloud warehouses over their SQL REST interfaces: Snowflake (SQL API v2),
//! BigQuery (jobs.query) and Databricks (SQL statement execution). Results
//! come back as strings and are paged.

use serde_json::{Value, json};

use super::{Conn, Db, Val};
use crate::v3::dialect::Dialect;

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder().http_status_as_error(false).build().into()
}

fn read(resp: Result<ureq::http::Response<ureq::Body>, ureq::Error>, what: &str) -> Result<(u16, Value), String> {
    let resp = resp.map_err(|e| format!("{what}: {e}"))?;
    let status = resp.status().as_u16();
    let text = resp.into_body().with_config().limit(1 << 34).read_to_string().map_err(|e| format!("{what}: {e}"))?;
    let v: Value = serde_json::from_str(&text).unwrap_or(Value::String(text));
    if status >= 400 {
        return Err(format!("{what} ({status}): {}", short(&v)));
    }
    Ok((status, v))
}

fn short(v: &Value) -> String {
    let s = v.to_string();
    s.chars().take(500).collect()
}

fn cells(row: &Value) -> Vec<Val> {
    row.as_array()
        .map(|a| a.iter().map(|x| x.as_str().map_or(Val::Null, |s| Val::Text(s.to_string()))).collect())
        .unwrap_or_default()
}

fn sleep() {
    std::thread::sleep(std::time::Duration::from_millis(250));
}

// ---- Snowflake ----------------------------------------------------------------------

pub struct Snowflake {
    url: String,
    token: String,
    token_type: String,
    context: Value,
    agent: ureq::Agent,
}

impl Snowflake {
    pub fn open(db: &Db) -> Result<Snowflake, String> {
        let token = db.opt("token")?.ok_or("snowflake: set options.token (for example \"${SNOWFLAKE_TOKEN}\")")?;
        let mut context = json!({});
        for k in ["warehouse", "database", "schema", "role"] {
            if let Some(v) = db.opt(k)? {
                context[k] = v.into();
            }
        }
        Ok(Snowflake {
            url: db.url()?.trim_end_matches('/').to_string(),
            token,
            token_type: db.opt("token_type")?.unwrap_or_else(|| "PROGRAMMATIC_ACCESS_TOKEN".into()),
            context,
            agent: agent(),
        })
    }

    fn get(&self, path: &str) -> Result<(u16, Value), String> {
        read(
            self.agent
                .get(format!("{}{path}", self.url))
                .header("Authorization", format!("Bearer {}", self.token))
                .header("X-Snowflake-Authorization-Token-Type", &self.token_type)
                .header("Accept", "application/json")
                .call(),
            "snowflake",
        )
    }
}

impl Conn for Snowflake {
    fn dialect(&self) -> Dialect {
        Dialect::Snowflake
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut body = self.context.clone();
        body["statement"] = sql.into();
        body["timeout"] = 3600.into();
        let (mut status, mut v) = read(
            self.agent
                .post(format!("{}/api/v2/statements", self.url))
                .header("Authorization", format!("Bearer {}", self.token))
                .header("X-Snowflake-Authorization-Token-Type", &self.token_type)
                .header("Accept", "application/json")
                .send_json(&body),
            "snowflake",
        )?;
        while status == 202 {
            sleep();
            let path = v["statementStatusUrl"].as_str().ok_or("snowflake: no status url")?.to_string();
            (status, v) = self.get(&path)?;
        }
        let handle = v["statementHandle"].as_str().unwrap_or_default().to_string();
        let parts = v["resultSetMetaData"]["partitionInfo"].as_array().map_or(1, |p| p.len().max(1));
        for p in 0..parts {
            let page =
                if p == 0 { v.clone() } else { self.get(&format!("/api/v2/statements/{handle}?partition={p}"))?.1 };
            for row in page["data"].as_array().into_iter().flatten() {
                f(&cells(row))?;
            }
        }
        Ok(())
    }
}

// ---- BigQuery -------------------------------------------------------------------------

pub struct BigQuery {
    project: String,
    dataset: Option<String>,
    location: Option<String>,
    token: String,
    agent: ureq::Agent,
}

impl BigQuery {
    pub fn open(db: &Db) -> Result<BigQuery, String> {
        let token = match db.opt("token")? {
            Some(t) => t,
            None => {
                let out = std::process::Command::new("gcloud")
                    .args(["auth", "print-access-token"])
                    .output()
                    .map_err(|_| "bigquery: set options.token or install and log in to gcloud")?;
                String::from_utf8_lossy(&out.stdout).trim().to_string()
            }
        };
        Ok(BigQuery {
            project: db.opt("project")?.ok_or("bigquery: options.project is required")?,
            dataset: db.opt("dataset")?,
            location: db.opt("location")?,
            token,
            agent: agent(),
        })
    }
}

impl Conn for BigQuery {
    fn dialect(&self) -> Dialect {
        Dialect::Bigquery
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let base = format!("https://bigquery.googleapis.com/bigquery/v2/projects/{}/queries", self.project);
        let mut sql = sql.to_string();
        if let Some(ds) = &self.dataset {
            sql = sql.replace("FROM INFORMATION_SCHEMA.", &format!("FROM `{ds}`.INFORMATION_SCHEMA."));
        }
        let mut body = json!({"query": sql, "useLegacySql": false, "maxResults": 50000, "timeoutMs": 60000});
        if let Some(ds) = &self.dataset {
            body["defaultDataset"] = json!({"projectId": self.project, "datasetId": ds});
        }
        if let Some(l) = &self.location {
            body["location"] = l.clone().into();
        }
        let auth = format!("Bearer {}", self.token);
        let (_, mut v) = read(self.agent.post(&base).header("Authorization", &auth).send_json(&body), "bigquery")?;
        let job = v["jobReference"]["jobId"].as_str().unwrap_or_default().to_string();
        let loc = v["jobReference"]["location"].as_str().unwrap_or_default().to_string();
        let page = |token: Option<&str>| -> Result<Value, String> {
            let mut url = format!("{base}/{job}?location={loc}&maxResults=50000&timeoutMs=60000");
            if let Some(t) = token {
                url.push_str(&format!("&pageToken={t}"));
            }
            Ok(read(self.agent.get(&url).header("Authorization", &auth).call(), "bigquery")?.1)
        };
        while v["jobComplete"].as_bool() == Some(false) {
            v = page(None)?;
        }
        loop {
            for row in v["rows"].as_array().into_iter().flatten() {
                let vals: Vec<Val> = row["f"]
                    .as_array()
                    .map(|a| a.iter().map(|c| c["v"].as_str().map_or(Val::Null, |s| Val::Text(s.into()))).collect())
                    .unwrap_or_default();
                f(&vals)?;
            }
            match v["pageToken"].as_str() {
                Some(t) => v = page(Some(t))?,
                None => break,
            }
        }
        Ok(())
    }
}

// ---- Databricks -----------------------------------------------------------------------

pub struct Databricks {
    url: String,
    token: String,
    warehouse: String,
    catalog: Option<String>,
    schema: Option<String>,
    agent: ureq::Agent,
}

impl Databricks {
    pub fn open(db: &Db) -> Result<Databricks, String> {
        Ok(Databricks {
            url: db.url()?.trim_end_matches('/').to_string(),
            token: db.opt("token")?.ok_or("databricks: set options.token (for example \"${DATABRICKS_TOKEN}\")")?,
            warehouse: db.opt("warehouse_id")?.ok_or("databricks: options.warehouse_id is required")?,
            catalog: db.opt("catalog")?,
            schema: db.opt("schema")?,
            agent: agent(),
        })
    }

    fn get(&self, path: &str) -> Result<Value, String> {
        Ok(read(
            self.agent
                .get(format!("{}{path}", self.url))
                .header("Authorization", format!("Bearer {}", self.token))
                .call(),
            "databricks",
        )?
        .1)
    }
}

impl Conn for Databricks {
    fn dialect(&self) -> Dialect {
        Dialect::Databricks
    }

    fn stream(&mut self, sql: &str, f: &mut dyn FnMut(&[Val]) -> Result<(), String>) -> Result<(), String> {
        let mut body = json!({"statement": sql, "warehouse_id": self.warehouse, "wait_timeout": "50s",
                              "on_wait_timeout": "CONTINUE", "disposition": "INLINE", "format": "JSON_ARRAY"});
        if let Some(c) = &self.catalog {
            body["catalog"] = c.clone().into();
        }
        if let Some(s) = &self.schema {
            body["schema"] = s.clone().into();
        }
        let (_, mut v) = read(
            self.agent
                .post(format!("{}/api/2.0/sql/statements", self.url))
                .header("Authorization", format!("Bearer {}", self.token))
                .send_json(&body),
            "databricks",
        )?;
        let id = v["statement_id"].as_str().unwrap_or_default().to_string();
        loop {
            match v["status"]["state"].as_str() {
                Some("SUCCEEDED") => break,
                Some("PENDING" | "RUNNING") => {
                    sleep();
                    v = self.get(&format!("/api/2.0/sql/statements/{id}"))?;
                }
                _ => return Err(format!("databricks: {}", short(&v["status"]))),
            }
        }
        let mut chunk = v["result"].clone();
        loop {
            for row in chunk["data_array"].as_array().into_iter().flatten() {
                f(&cells(row))?;
            }
            match chunk["next_chunk_internal_link"].as_str() {
                Some(link) => chunk = self.get(link)?,
                None => break,
            }
        }
        Ok(())
    }
}
