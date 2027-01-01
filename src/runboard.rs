//! Transport-level replay records and correlation with separately emitted agent runs.
use crate::model::{ReplayRecord, now};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
};

pub fn directory() -> PathBuf {
    std::env::var_os("RUNBOARD_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."))
                .join(".runboard/runs")
        })
}
pub struct Trace {
    file: fs::File,
    id: String,
}
impl Trace {
    pub fn begin(record: &ReplayRecord) -> Option<Self> {
        let dir = directory();
        fs::create_dir_all(&dir).ok()?;
        let id = format!("telemetry-replay-{}", record.id);
        let file = fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(dir.join(format!("{id}.jsonl")))
            .ok()?;
        let mut t = Self { file, id };
        t.event("run.start", json!({
            "run_type":"agent", "solution":"telemetry-lab", "title":record.scenario_name,
            "attrs": {"replay_id":record.id, "scenario_id":record.scenario_id, "speed":record.speed, "pid": std::process::id(), "emitter": "telemetry-lab/1"}
        }));
        Some(t)
    }
    fn event(&mut self, kind: &str, mut fields: Value) {
        fields["v"] = json!(1);
        fields["ts"] = json!(now());
        fields["run"] = json!(self.id);
        fields["kind"] = json!(kind);
        if let Ok(mut bytes) = serde_json::to_vec(&fields) {
            bytes.push(b'\n');
            let _ = self.file.write_all(&bytes);
            let _ = self.file.flush();
        }
    }
    pub fn finish(&mut self, record: &ReplayRecord) {
        let (status, outcome, level) = match record.status.as_str() {
            "Completed" => ("ok", "REPLAY_COMPLETED", "good"),
            "Cancelled" => ("cancelled", "REPLAY_CANCELLED", "warn"),
            _ => ("error", "REPLAY_FAILED", "bad"),
        };
        self.event("run.end", json!({"status":status,"outcome":outcome,"outcome_level":level,
            "metrics":{"messages_acknowledged":record.sent,"messages_expected":record.total,"elapsed_ms":record.elapsed_ms},
            "attrs":{"detail":record.detail}}));
    }
}
#[derive(Clone, Debug)]
pub struct LinkedRun {
    pub id: String,
    pub solution: String,
    pub outcome: String,
    pub path: PathBuf,
}
pub fn find_linked(replay_id: &str) -> Vec<LinkedRun> {
    let Ok(entries) = fs::read_dir(directory()) else {
        return Vec::new();
    };
    let mut paths: Vec<_> = entries
        .flatten()
        .filter_map(|e| {
            let p = e.path();
            if p.extension().and_then(|v| v.to_str()) != Some("jsonl") {
                return None;
            }
            let modified = e.metadata().ok()?.modified().ok()?;
            Some((modified, p))
        })
        .collect();
    paths.sort_by_key(|v| std::cmp::Reverse(v.0));
    let mut found = Vec::new();
    for (_, path) in paths.into_iter().take(1000) {
        let Ok(file) = fs::File::open(&path) else {
            continue;
        };
        let mut lines = BufReader::new(file).lines();
        let Some(Ok(first)) = lines.next() else {
            continue;
        };
        let Ok(first) = serde_json::from_str::<Value>(&first) else {
            continue;
        };
        if first["kind"] != "run.start" || first["attrs"]["replay_id"].as_str() != Some(replay_id) {
            continue;
        }
        let Some(id) = first["run"].as_str() else {
            continue;
        };
        let mut outcome = "In progress / incomplete".to_owned();
        for line in lines.map_while(Result::ok) {
            if let Ok(v) = serde_json::from_str::<Value>(&line)
                && v["kind"] == "run.end"
            {
                outcome = v["outcome"]
                    .as_str()
                    .or(v["status"].as_str())
                    .unwrap_or("Ended")
                    .to_owned();
            }
        }
        found.push(LinkedRun {
            id: id.to_owned(),
            solution: first["solution"].as_str().unwrap_or("unknown").to_owned(),
            outcome,
            path,
        });
    }
    found
}
