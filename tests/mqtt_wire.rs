use serde_json::json;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};
use telemetry_lab::{
    model::{self, ReplayRecord, Sample, Scenario},
    mqtt::{Capture, Replay, Speed},
};

fn packet(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut h = [0; 1];
    s.read_exact(&mut h).unwrap();
    let mut len = 0;
    let mut mult = 1;
    loop {
        let mut b = [0; 1];
        s.read_exact(&mut b).unwrap();
        len += ((b[0] & 127) as usize) * mult;
        if b[0] & 128 == 0 {
            break;
        }
        mult *= 128;
        assert!(mult <= 128usize.pow(3));
    }
    let mut body = vec![0; len];
    s.read_exact(&mut body).unwrap();
    (h[0], body)
}
fn frame(s: &mut TcpStream, type_byte: u8, body: &[u8]) {
    let mut result = vec![type_byte];
    let mut len = body.len();
    loop {
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 128;
        }
        result.push(b);
        if len == 0 {
            break;
        }
    }
    result.extend(body);
    s.write_all(&result).unwrap();
    s.flush().unwrap();
}
fn handshake(s: &mut TcpStream) {
    s.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(8))).unwrap();
    assert_eq!(packet(s).0 >> 4, 1);
    frame(s, 0x20, &[0, 0]);
}
#[test]
fn real_socket_capture_and_acknowledged_isolated_replay() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("loopback socket required");
    let addr = listener.local_addr().unwrap().to_string();
    let broker = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        handshake(&mut s);
        let (h, body) = packet(&mut s);
        assert_eq!(h >> 4, 8);
        frame(&mut s, 0x90, &[body[0], body[1], 0]);
        let topic = b"windfarm/WT-01/telemetry";
        let mut payload = Vec::new();
        payload.extend((topic.len() as u16).to_be_bytes());
        payload.extend(topic);
        payload.extend(br#"{"vibration":2.1,"seq":1}"#);
        frame(&mut s, 0x30, &payload);
        thread::sleep(Duration::from_millis(250));
        drop(s);
        let (mut s, _) = listener.accept().unwrap();
        handshake(&mut s);
        for i in 0..2 {
            let (h, body) = packet(&mut s);
            assert_eq!(h >> 4, 3);
            assert_eq!((h >> 1) & 3, 1);
            let n = u16::from_be_bytes([body[0], body[1]]) as usize;
            let t = std::str::from_utf8(&body[2..2 + n]).unwrap();
            assert_eq!(t, "telemetry-lab/replay/wire-test/windfarm/WT-01/telemetry");
            let p: serde_json::Value = serde_json::from_slice(&body[4 + n..]).unwrap();
            assert_eq!(p["seq"], i);
            assert_eq!(p["vibration"], 2.1);
            frame(&mut s, 0x40, &body[2 + n..4 + n]);
        }
        // Keep the broker connected until the client closes normally.
        assert_eq!(packet(&mut s).0 >> 4, 14);
    });
    let capture = Capture::connect(&addr, "windfarm/#").unwrap();
    let inc = capture
        .rx
        .recv_timeout(Duration::from_secs(6))
        .expect("captured MQTT sample");
    assert_eq!(inc.sample.payload["vibration"], 2.1);
    capture.stop();
    drop(capture);
    let s = Scenario::new(
        "Wire test",
        (0..2)
            .map(|i| Sample {
                offset_ms: i * 10,
                topic: "windfarm/WT-01/telemetry".into(),
                payload: json!({"seq":i,"vibration":2.1}),
            })
            .collect(),
    );
    let r = ReplayRecord {
        id: "wire-test".into(),
        scenario_id: s.id.clone(),
        scenario_name: s.name.clone(),
        started_at: model::now(),
        expected_outcome: String::new(),
        status: "Connecting".into(),
        sent: 0,
        total: 2,
        elapsed_ms: 0,
        detail: String::new(),
        assessment: "Not assessed".into(),
        notes: String::new(),
        speed: "100×".into(),
        rebase_timestamps: false,
    };
    let replay = Replay::start(
        &addr,
        r,
        model::prepare(&s).unwrap(),
        Speed::Hundred,
        false,
        false,
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let r = replay.snapshot();
        if Replay::is_done(&r) {
            assert_eq!(r.status, "Completed", "{}", r.detail);
            assert_eq!(r.sent, 2);
            break;
        }
        assert!(Instant::now() < deadline, "Replay did not complete");
        thread::sleep(Duration::from_millis(30));
    }
    broker.join().unwrap();
}
