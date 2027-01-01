use crate::model::{MAX_SCENARIO_BYTES, ReplayRecord, Scenario, prepare};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufReader, BufWriter, Write},
    path::{Path, PathBuf},
};

pub struct Store {
    conn: Connection,
}
#[derive(Clone, Debug)]
pub struct Summary {
    pub id: String,
    pub name: String,
    pub updated: String,
    pub count: usize,
    pub duration_s: f64,
    pub rules: usize,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn)
    }
    pub fn memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }
    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=3000;
          CREATE TABLE IF NOT EXISTS scenarios (id TEXT PRIMARY KEY, name TEXT NOT NULL, updated TEXT NOT NULL, count INTEGER NOT NULL, duration REAL NOT NULL, rules INTEGER NOT NULL, body TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS replays (id TEXT PRIMARY KEY, started TEXT NOT NULL, body TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS revisions (digest TEXT PRIMARY KEY, body TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS replay_inputs (replay_id TEXT PRIMARY KEY, digest TEXT NOT NULL);")?;
        Ok(Self { conn })
    }
    pub fn save(&self, scenario: &Scenario) -> Result<()> {
        scenario.validate()?;
        let body = serde_json::to_string(scenario)?;
        ensure!(
            body.len() <= MAX_SCENARIO_BYTES,
            "Serialized scenario exceeds 72 MiB."
        );
        self.conn.execute("INSERT INTO scenarios VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(id) DO UPDATE SET name=excluded.name, updated=excluded.updated, count=excluded.count,
            duration=excluded.duration, rules=excluded.rules, body=excluded.body",
            params![scenario.id, scenario.name, crate::model::now(), scenario.samples.len() as i64, scenario.duration_s(), scenario.rules.len() as i64, body])?;
        Ok(())
    }
    pub fn list(&self) -> Result<Vec<Summary>> {
        let mut q = self.conn.prepare(
            "SELECT id, name, updated, count, duration, rules FROM scenarios ORDER BY updated DESC",
        )?;
        Ok(q.query_map([], |r| {
            Ok(Summary {
                id: r.get(0)?,
                name: r.get(1)?,
                updated: r.get(2)?,
                count: r.get::<_, i64>(3)? as usize,
                duration_s: r.get(4)?,
                rules: r.get::<_, i64>(5)? as usize,
            })
        })?
        .collect::<std::result::Result<_, _>>()?)
    }
    pub fn load(&self, id: &str) -> Result<Scenario> {
        let body: String =
            self.conn
                .query_row("SELECT body FROM scenarios WHERE id=?1", [id], |r| r.get(0))?;
        let s: Scenario = serde_json::from_str(&body)?;
        s.validate()?;
        Ok(s)
    }
    pub fn delete(&self, id: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM scenarios WHERE id=?1", [id])?;
        Ok(())
    }
    /// Record the exact authored input before any messages are sent.
    /// Identical scenario revisions share one immutable body.
    pub fn snapshot_replay(&mut self, r: &ReplayRecord, scenario: &Scenario) -> Result<String> {
        scenario.validate()?;
        let body = serde_json::to_string(scenario)?;
        ensure!(
            body.len() <= MAX_SCENARIO_BYTES,
            "Serialized scenario exceeds 72 MiB."
        );
        let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO revisions VALUES (?1,?2)",
            params![digest, body],
        )?;
        tx.execute(
            "INSERT INTO replay_inputs VALUES (?1,?2)",
            params![r.id, digest],
        )?;
        tx.execute(
            "INSERT INTO replays VALUES (?1,?2,?3)",
            params![r.id, r.started_at, serde_json::to_string(r)?],
        )?;
        tx.commit()?;
        Ok(digest)
    }
    pub fn replay_input(&self, id: &str) -> Result<Scenario> {
        let body: String = self.conn.query_row("SELECT revisions.body FROM revisions JOIN replay_inputs USING(digest) WHERE replay_id=?1", [id], |row| row.get(0))?;
        let scenario: Scenario = serde_json::from_str(&body)?;
        scenario.validate()?;
        Ok(scenario)
    }
    pub fn save_replay(&self, r: &ReplayRecord) -> Result<()> {
        self.conn.execute("INSERT INTO replays VALUES (?1,?2,?3) ON CONFLICT(id) DO UPDATE SET body=excluded.body",
            params![r.id, r.started_at, serde_json::to_string(r)?])?;
        Ok(())
    }
    pub fn replays(&self) -> Result<Vec<ReplayRecord>> {
        let mut q = self
            .conn
            .prepare("SELECT body FROM replays ORDER BY started DESC LIMIT 500")?;
        let rows = q.query_map([], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }
}
pub fn default_path() -> PathBuf {
    if let Some(p) = std::env::var_os("TELEMETRY_LAB_DB") {
        return p.into();
    }
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".telemetry-lab").join("lab.sqlite3")
}
pub fn import(path: &Path) -> Result<Scenario> {
    ensure!(
        fs::metadata(path)?.len() <= MAX_SCENARIO_BYTES as u64,
        "File exceeds 72 MiB."
    );
    let s: Scenario = serde_json::from_reader(BufReader::new(fs::File::open(path)?))
        .context("Not a Telemetry Lab scenario")?;
    s.validate()?;
    Ok(s)
}
pub fn export_json(path: &Path, s: &Scenario) -> Result<()> {
    s.validate()?;
    let mut writer = BufWriter::new(fs::File::create(path)?);
    serde_json::to_writer(&mut writer, s)?;
    writer.flush()?;
    Ok(())
}
pub fn export_csv(path: &Path, s: &Scenario) -> Result<()> {
    let p = prepare(s)?;
    let fields = s.fields();
    let mut w = csv::Writer::from_path(path)?;
    let mut header = vec!["offset_ms".to_string(), "topic".to_string()];
    header.extend(fields.clone());
    header.push("payload_json".into());
    w.write_record(header)?;
    for sample in p.samples {
        let mut row = vec![sample.offset_ms.to_string(), sample.topic];
        row.extend(fields.iter().map(|k| {
            sample
                .payload
                .get(k)
                .map(|v| v.to_string())
                .unwrap_or_default()
        }));
        row.push(serde_json::to_string(&sample.payload)?);
        w.write_record(row)?;
    }
    w.flush()?;
    Ok(())
}
