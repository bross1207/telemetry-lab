use serde_json::json;
use telemetry_lab::{
    model::{self, FaultKind, FaultRule, ReplayRecord, Sample, Scenario},
    mqtt::broker_addr,
    store::{self, Store},
};

fn scenario() -> Scenario {
    Scenario::new("Fixture", (0..6).map(|i| Sample {
        offset_ms: i*1000, topic: "windfarm/WT-01/telemetry".into(),
        payload: json!({"seq": i, "ts_ms": 0, "ts":"1970-01-01T00:00:00.000Z", "vibration":i as f64 + 1.0, "label":"unchanged"}),
    }).collect())
}
fn values(s: &Scenario) -> Vec<f64> {
    model::prepare(s)
        .unwrap()
        .samples
        .iter()
        .map(|s| s.payload["vibration"].as_f64().unwrap())
        .collect()
}
#[test]
fn drift_and_duration_preserve_original() {
    let mut s = scenario();
    let before = s.samples.clone();
    let mut r = FaultRule::new("vibration".into());
    r.start_s = 1.0;
    r.duration_s = 3.0;
    r.magnitude = 60.0;
    s.rules.push(r);
    assert_eq!(values(&s), vec![1., 2., 4., 6., 5., 6.]);
    assert_eq!(s.samples, before);
}
#[test]
fn spike_freeze_offset_noise_drop() {
    let mut s = scenario();
    let mut r = FaultRule::new("vibration".into());
    r.start_s = 1.;
    r.duration_s = 3.;
    r.magnitude = 10.;
    for (kind, expected) in [
        (FaultKind::Spike, vec![1., 12., 3., 4., 5., 6.]),
        (FaultKind::Freeze, vec![1., 2., 2., 2., 5., 6.]),
        (FaultKind::Offset, vec![1., 12., 13., 14., 5., 6.]),
    ] {
        r.kind = kind;
        s.rules = vec![r.clone()];
        assert_eq!(values(&s), expected);
    }
    r.kind = FaultKind::Noise;
    s.rules = vec![r.clone()];
    assert_eq!(values(&s), values(&s));
    assert_ne!(values(&s), vec![1., 2., 3., 4., 5., 6.]);
    r.kind = FaultKind::Drop;
    r.magnitude = 2.;
    r.duration_s = 0.;
    s.rules = vec![r];
    let p = model::prepare(&s).unwrap();
    assert_eq!(p.dropped, 2);
    assert_eq!(
        p.samples.iter().map(|s| s.offset_ms).collect::<Vec<_>>(),
        vec![0, 1000, 3000, 5000]
    );
}
#[test]
fn topic_scoping_and_multirule_order() {
    let mut s = scenario();
    s.samples[2].topic = "windfarm/WT-02/telemetry".into();
    let mut r = FaultRule::new("vibration".into());
    r.kind = FaultKind::Offset;
    r.topic = "windfarm/WT-01/telemetry".into();
    r.start_s = 0.;
    r.magnitude = 5.;
    s.rules.push(r.clone());
    r.magnitude = 2.;
    s.rules.push(r);
    assert_eq!(values(&s), vec![8., 9., 3., 11., 12., 13.]);
}
#[test]
fn broker_and_publish_isolation() {
    assert_eq!(
        broker_addr("localhost").unwrap(),
        ("localhost".into(), 1883)
    );
    assert_eq!(
        broker_addr("mqtt://127.0.0.1:1884").unwrap(),
        ("127.0.0.1".into(), 1884)
    );
    assert_eq!(broker_addr("[::1]:1883").unwrap(), ("::1".into(), 1883));
    for input in [
        "",
        "https://example.com",
        "host:0",
        "host:",
        "user:secret@host",
    ] {
        assert!(broker_addr(input).is_err());
    }
    assert_eq!(
        model::replay_topic("run_1", "windfarm/WT-01/telemetry").unwrap(),
        "telemetry-lab/replay/run_1/windfarm/WT-01/telemetry"
    );
    assert!(model::replay_topic("../bad", "x").is_err());
    assert!(model::replay_topic("ok", "windfarm/#").is_err());
}
#[test]
fn timestamps_rebased_without_other_changes() {
    let s = scenario();
    let p = model::rebase_payload(&s.samples[2], 1000);
    assert_eq!(p["ts_ms"], 3000);
    assert_eq!(p["ts"], "1970-01-01T00:00:03.000Z");
    assert_eq!(p["seq"], 2);
    assert_eq!(p["label"], "unchanged");
}
#[test]
fn validate_untrusted_scenario() {
    let mut s = scenario();
    s.samples[2].offset_ms = 0;
    assert!(s.validate().is_err());
    let mut s = scenario();
    s.samples[0].payload = json!(["not object"]);
    assert!(s.validate().is_err());
    let mut s = scenario();
    s.samples[0].topic = "wild/#".into();
    assert!(s.validate().is_err());
    let mut s = scenario();
    let mut r = FaultRule::new("vibration".into());
    r.magnitude = f64::INFINITY;
    s.rules.push(r);
    assert!(s.validate().is_err());
}
#[test]
fn sqlite_roundtrip_and_csv() {
    let d = std::env::temp_dir().join(format!("telemetry-lab-test-{}", model::id()));
    std::fs::create_dir_all(&d).unwrap();
    let mut s = model::demo();
    let file = d.join("lab.sqlite");
    {
        let db = Store::open(&file).unwrap();
        db.save(&s).unwrap();
        s.name = "Updated scenario".into();
        db.save(&s).unwrap();
        assert_eq!(db.list().unwrap().len(), 1);
    }
    let mut db = Store::open(&file).unwrap();
    assert_eq!(db.load(&s.id).unwrap(), s);
    let json_path = d.join("scenario.json");
    store::export_json(&json_path, &s).unwrap();
    assert_eq!(store::import(&json_path).unwrap(), s);
    let csv_path = d.join("scenario.csv");
    store::export_csv(&csv_path, &s).unwrap();
    let mut csv = csv::Reader::from_path(csv_path).unwrap();
    assert_eq!(csv.records().count(), s.samples.len());
    let r = ReplayRecord {
        id: model::id(),
        scenario_id: s.id.clone(),
        scenario_name: s.name.clone(),
        started_at: model::now(),
        expected_outcome: s.expected_outcome.clone(),
        status: "Completed".into(),
        total: 181,
        sent: 181,
        elapsed_ms: 1700,
        detail: "Acknowledged".into(),
        assessment: "Not assessed".into(),
        notes: String::new(),
        speed: "100×".into(),
        rebase_timestamps: false,
    };
    let digest = db.snapshot_replay(&r, &s).unwrap();
    assert_eq!(digest.len(), 64);
    let mut edited = s.clone();
    edited.name = "Changed after replay".into();
    db.save(&edited).unwrap();
    assert_eq!(db.replay_input(&r.id).unwrap(), s);
    db.save_replay(&r).unwrap();
    assert_eq!(db.replays().unwrap()[0].sent, 181);
    db.delete(&s.id).unwrap();
    assert!(db.list().unwrap().is_empty());
    assert_eq!(db.replays().unwrap().len(), 1);
    drop(db);
    std::fs::remove_dir_all(d).unwrap();
}
