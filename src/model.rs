use anyhow::{Result, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

pub const MAX_SAMPLES: usize = 50_000;
pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const MAX_CAPTURE_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_SCENARIO_BYTES: usize = 72 * 1024 * 1024;
pub const MAX_RULES: usize = 32;

pub fn id() -> String {
    Uuid::new_v4().simple().to_string()
}
pub fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Sample {
    pub offset_ms: u64,
    pub topic: String,
    pub payload: Value,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    Drift,
    Offset,
    Spike,
    Freeze,
    Noise,
    Drop,
}
impl FaultKind {
    pub const ALL: [Self; 6] = [
        Self::Drift,
        Self::Offset,
        Self::Spike,
        Self::Freeze,
        Self::Noise,
        Self::Drop,
    ];
    pub fn label(self) -> &'static str {
        match self {
            Self::Drift => "Gradual drift",
            Self::Offset => "Fixed offset",
            Self::Spike => "Single spike",
            Self::Freeze => "Frozen value",
            Self::Noise => "Added noise",
            Self::Drop => "Missing messages",
        }
    }
    pub fn explanation(self) -> &'static str {
        match self {
            Self::Drift => "Adds magnitude per minute after the start.",
            Self::Offset => "Adds magnitude to every matching value in the interval.",
            Self::Spike => "Adds magnitude to the first matching value per topic in the interval.",
            Self::Freeze => "Holds the first value per topic for the interval.",
            Self::Noise => "Adds deterministic noise between −magnitude and +magnitude.",
            Self::Drop => "Drops every Nth matching message (magnitude rounded to N, minimum 1).",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FaultRule {
    pub kind: FaultKind,
    pub field: String,
    /// Empty means all captured topics; otherwise an exact MQTT topic.
    pub topic: String,
    pub start_s: f64,
    /// Zero means until end of scenario.
    pub duration_s: f64,
    pub magnitude: f64,
    pub seed: u64,
}
impl FaultRule {
    pub fn new(field: String) -> Self {
        Self {
            kind: FaultKind::Drift,
            field,
            topic: String::new(),
            start_s: 15.0,
            duration_s: 0.0,
            magnitude: 0.22,
            seed: 42,
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.start_s.is_finite() && self.start_s >= 0.0 && self.start_s <= 86400.0,
            "Fault start must be 0–86400 seconds."
        );
        ensure!(
            self.duration_s.is_finite() && self.duration_s >= 0.0 && self.duration_s <= 86400.0,
            "Duration must be 0–86400 seconds."
        );
        ensure!(
            self.magnitude.is_finite() && self.magnitude.abs() <= 1e9,
            "Magnitude must be finite and at most 1e9."
        );
        ensure!(
            self.kind != FaultKind::Drop || self.magnitude >= 1.0,
            "Drop interval must be at least 1."
        );
        ensure!(
            self.kind == FaultKind::Drop || !self.field.is_empty(),
            "Choose a numeric field."
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Scenario {
    pub schema_version: u32,
    pub id: String,
    pub name: String,
    pub created_at: String,
    pub expected_outcome: String,
    pub samples: Vec<Sample>,
    pub rules: Vec<FaultRule>,
}
impl Scenario {
    pub fn new(name: impl Into<String>, samples: Vec<Sample>) -> Self {
        Self {
            schema_version: 1,
            id: id(),
            name: name.into(),
            created_at: now(),
            expected_outcome: String::new(),
            samples,
            rules: vec![],
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(self.schema_version == 1, "Unsupported scenario schema.");
        ensure!(
            !self.name.trim().is_empty() && self.name.len() <= 160,
            "Enter a scenario name (1–160 bytes)."
        );
        ensure!(
            !self.id.is_empty()
                && self.id.len() <= 100
                && self
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "Invalid scenario ID."
        );
        ensure!(
            !self.samples.is_empty() && self.samples.len() <= MAX_SAMPLES,
            "Scenario must have 1–{MAX_SAMPLES} messages."
        );
        ensure!(
            self.rules.len() <= MAX_RULES && self.expected_outcome.len() <= 16_000,
            "Scenario metadata exceeds limits."
        );
        let mut size = 0usize;
        let mut last = 0;
        for s in &self.samples {
            ensure!(
                s.offset_ms >= last && s.offset_ms <= 86_400_000,
                "Offsets must be ordered and within 24 hours."
            );
            last = s.offset_ms;
            ensure!(valid_topic(&s.topic), "Invalid recorded MQTT topic.");
            ensure!(
                s.payload.is_object(),
                "Only JSON object messages are supported."
            );
            let len = serde_json::to_vec(&s.payload)?.len();
            ensure!(len <= MAX_PAYLOAD_BYTES, "Payload exceeds 64 KiB.");
            size = size.saturating_add(len + s.topic.len());
            ensure!(
                size <= MAX_CAPTURE_BYTES,
                "Scenario exceeds 64 MiB of payloads."
            );
        }
        for rule in &self.rules {
            rule.validate()?;
        }
        Ok(())
    }
    pub fn duration_s(&self) -> f64 {
        self.samples
            .last()
            .map_or(0., |s| s.offset_ms as f64 / 1000.)
    }
    pub fn fields(&self) -> Vec<String> {
        fields(self.samples.iter())
    }
}

pub fn fields<'a>(samples: impl Iterator<Item = &'a Sample>) -> Vec<String> {
    let mut result = BTreeSet::new();
    for sample in samples {
        if let Some(o) = sample.payload.as_object() {
            for (k, v) in o {
                if v.is_number() && !matches!(k.as_str(), "ts_ms" | "seq") {
                    result.insert(k.clone());
                }
            }
        }
    }
    result.into_iter().collect()
}

pub fn valid_topic(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= 4096
        && !topic.contains(['#', '+', '\0'])
        && !topic.starts_with('$')
}

#[derive(Clone, Debug)]
pub struct Prepared {
    pub samples: Vec<Sample>,
    pub affected: usize,
    pub dropped: usize,
}

pub fn prepare(scenario: &Scenario) -> Result<Prepared> {
    scenario.validate()?;
    let mut state: Vec<HashMap<String, (u64, Option<f64>)>> =
        scenario.rules.iter().map(|_| HashMap::new()).collect();
    let mut out = Vec::with_capacity(scenario.samples.len());
    let mut affected = 0;
    let mut dropped = 0;
    for s in &scenario.samples {
        let mut modified = s.clone();
        let mut changed = false;
        let mut remove = false;
        let t = s.offset_ms as f64 / 1000.0;
        for (i, rule) in scenario.rules.iter().enumerate() {
            if t < rule.start_s
                || (rule.duration_s > 0.0 && t >= rule.start_s + rule.duration_s)
                || (!rule.topic.is_empty() && rule.topic != s.topic)
            {
                continue;
            }
            let counter = state[i].entry(s.topic.clone()).or_insert((0, None));
            if rule.kind == FaultKind::Drop {
                counter.0 += 1;
                if counter
                    .0
                    .is_multiple_of(rule.magnitude.round().max(1.0) as u64)
                {
                    remove = true;
                }
                continue;
            }
            let Some(value) = modified.payload.get(&rule.field).and_then(Value::as_f64) else {
                continue;
            };
            counter.0 += 1;
            let next = match rule.kind {
                FaultKind::Drift => value + rule.magnitude * (t - rule.start_s) / 60.0,
                FaultKind::Offset => value + rule.magnitude,
                FaultKind::Spike => {
                    if counter.0 == 1 {
                        value + rule.magnitude
                    } else {
                        value
                    }
                }
                FaultKind::Freeze => *counter.1.get_or_insert(value),
                FaultKind::Noise => value + rule.magnitude.abs() * unit_noise(rule.seed, counter.0),
                FaultKind::Drop => unreachable!(),
            };
            ensure!(next.is_finite(), "Fault produced a non-finite number.");
            if next != value {
                modified.payload[&rule.field] = json!(next);
                changed = true;
            }
        }
        if remove {
            dropped += 1;
        } else {
            if changed {
                affected += 1;
            }
            out.push(modified);
        }
    }
    Ok(Prepared {
        samples: out,
        affected,
        dropped,
    })
}

fn unit_noise(seed: u64, index: u64) -> f64 {
    let mut z = seed.wrapping_add(index.wrapping_mul(0x9e3779b97f4a7c15));
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^= z >> 31;
    ((z >> 11) as f64 / (1u64 << 53) as f64) * 2.0 - 1.0
}

/// Only pre-existing timestamps are rebased. Recorded values, seq and IDs remain unchanged.
pub fn rebase_payload(sample: &Sample, start_ms: i64) -> Value {
    let mut p = sample.payload.clone();
    let target = start_ms.saturating_add(sample.offset_ms as i64);
    if p.get("ts_ms").is_some() {
        p["ts_ms"] = json!(target);
    }
    if p.get("ts").is_some()
        && let Some(t) = DateTime::<Utc>::from_timestamp_millis(target)
    {
        p["ts"] = json!(t.to_rfc3339_opts(SecondsFormat::Millis, true));
    }
    p
}

pub fn replay_topic(run: &str, source: &str) -> Result<String> {
    ensure!(
        !run.is_empty()
            && run.len() <= 100
            && run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "Invalid replay ID."
    );
    ensure!(valid_topic(source), "Invalid source topic.");
    let topic = format!("telemetry-lab/replay/{run}/{source}");
    if topic.len() > 65535 {
        bail!("MQTT topic too long.");
    }
    Ok(topic)
}

/// Explicit synthetic training fixture. No broker or inference is required.
pub fn demo() -> Scenario {
    let base = 1_797_859_170_000i64;
    let samples = (0..=180).map(|i| {
        let t = i as f64;
        let wind = 9.7 + 0.18 * (t * 0.19).sin();
        let offset_ms = i * 1000;
        let stamp = base + offset_ms as i64;
        Sample {
            offset_ms,
            topic: "windfarm/WT-01/telemetry".into(),
            payload: json!({
                "turbine_id": "WT-01", "ts_ms": stamp,
                "ts": DateTime::<Utc>::from_timestamp_millis(stamp).unwrap().to_rfc3339_opts(SecondsFormat::Millis, true),
                "seq": i + 1, "wind_speed_m_s": wind,
                "rotor_speed_rpm": 12.1 + 0.15 * (t * 0.16).sin(),
                "power_kw": 1260.0 + 28.0 * (t * 0.19).sin(),
                "generator_temp_c": 40.0 + 0.18 * (t * 0.05).sin(),
                "vibration_mm_s": 1.8 + 0.12 * (t * 0.44).sin(),
                "state": "generating", "alarms": [], "simulated": true,
            }),
        }
    }).collect();
    let mut s = Scenario::new("WT-01 · Bearing degradation", samples);
    s.expected_outcome = "Detect increasing vibration at stable rotor speed; investigate suspected bearing degradation. Do not claim a confirmed root cause.".into();
    let mut rule = FaultRule::new("vibration_mm_s".into());
    rule.start_s = 30.0;
    rule.magnitude = 1.7;
    s.rules.push(rule);
    s
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayRecord {
    pub id: String,
    pub scenario_id: String,
    pub scenario_name: String,
    pub started_at: String,
    pub expected_outcome: String,
    pub status: String,
    pub sent: usize,
    pub total: usize,
    pub elapsed_ms: u64,
    pub detail: String,
    pub assessment: String,
    pub notes: String,
    pub speed: String,
    #[serde(default)]
    pub rebase_timestamps: bool,
}
