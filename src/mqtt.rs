use crate::model::{self, Prepared, ReplayRecord, Sample};
use anyhow::{Context, Result, bail, ensure};
use crossbeam_channel::{Receiver, bounded};
use rumqttc::{
    Client, Connection, Event, MqttOptions, Packet, QoS, RecvTimeoutError, SubscribeReasonCode,
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub fn broker_addr(input: &str) -> Result<(String, u16)> {
    let input = input.trim().strip_prefix("mqtt://").unwrap_or(input.trim());
    ensure!(
        !input.is_empty()
            && !input.contains(['/', '@', '?', '#'])
            && !input.chars().any(char::is_whitespace),
        "Enter a broker host or host:port (plain MQTT)."
    );
    let (host, port) = if let Some(s) = input.strip_prefix('[') {
        let (host, rest) = s.split_once(']').context("Close the IPv6 address with ]")?;
        let port = if rest.is_empty() {
            1883
        } else {
            rest.strip_prefix(':')
                .context("Invalid IPv6 port")?
                .parse()?
        };
        (host.to_owned(), port)
    } else if let Some((host, port)) = input.rsplit_once(':') {
        ensure!(!host.contains(':'), "Put IPv6 addresses inside brackets.");
        (host.to_owned(), port.parse()?)
    } else {
        (input.to_owned(), 1883)
    };
    ensure!(
        !host.is_empty() && port != 0,
        "Invalid broker host or port."
    );
    Ok((host, port))
}
fn options(input: &str, prefix: &str) -> Result<MqttOptions> {
    let (host, port) = broker_addr(input)?;
    let client_id = format!("{prefix}-{}", &model::id()[..12]);
    let mut o = MqttOptions::new(client_id, host, port);
    o.set_keep_alive(Duration::from_secs(10));
    o.set_clean_session(true);
    o.set_max_packet_size(128 * 1024, 128 * 1024);
    Ok(o)
}

#[derive(Clone, Debug)]
pub struct Incoming {
    pub received: Instant,
    pub sample: Sample,
    pub bytes: usize,
}
pub struct Capture {
    pub rx: Receiver<Incoming>,
    pub status: Arc<Mutex<String>>,
    pub received: Arc<AtomicU64>,
    pub invalid: Arc<AtomicU64>,
    pub overflow: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
}
impl Capture {
    pub fn connect(broker: &str, topic: &str) -> Result<Self> {
        let o = options(broker, "tl-cap")?;
        ensure!(
            rumqttc::valid_filter(topic) && !topic.is_empty() && !topic.contains('\0'),
            "Invalid MQTT subscription filter."
        );
        let (tx, rx) = bounded::<Incoming>(512);
        let status = Arc::new(Mutex::new("Connecting…".to_string()));
        let received = Arc::new(AtomicU64::new(0));
        let invalid = Arc::new(AtomicU64::new(0));
        let overflow = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (st, rc, inv, ov, cancel) = (
            status.clone(),
            received.clone(),
            invalid.clone(),
            overflow.clone(),
            stop.clone(),
        );
        let topic = topic.to_owned();
        thread::Builder::new()
            .name("telemetry-capture".into())
            .spawn(move || {
                let (client, mut connection) = Client::new(o, 16);
                let mut connected = false;
                while !cancel.load(Ordering::Relaxed) {
                    let timeout = if connected {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_secs(5)
                    };
                    match connection.recv_timeout(timeout) {
                        Ok(Ok(Event::Incoming(Packet::ConnAck(_)))) => {
                            connected = true;
                            *st.lock().unwrap() = "Subscribing…".into();
                            if let Err(e) = client.try_subscribe(&topic, QoS::AtMostOnce) {
                                *st.lock().unwrap() = format!("Subscription error: {e}");
                            }
                        }
                        Ok(Ok(Event::Incoming(Packet::SubAck(ack)))) => {
                            *st.lock().unwrap() = if ack
                                .return_codes
                                .iter()
                                .any(|c| matches!(c, SubscribeReasonCode::Failure))
                            {
                                "Subscription rejected".into()
                            } else {
                                "Connected".into()
                            };
                        }
                        Ok(Ok(Event::Incoming(Packet::Publish(p)))) => {
                            rc.fetch_add(1, Ordering::Relaxed);
                            let bytes = p.payload.len() + p.topic.len();
                            if p.payload.len() > model::MAX_PAYLOAD_BYTES
                                || !model::valid_topic(&p.topic)
                            {
                                inv.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            let Ok(payload) =
                                serde_json::from_slice::<serde_json::Value>(&p.payload)
                            else {
                                inv.fetch_add(1, Ordering::Relaxed);
                                continue;
                            };
                            if !payload.is_object() {
                                inv.fetch_add(1, Ordering::Relaxed);
                                continue;
                            }
                            let incoming = Incoming {
                                received: Instant::now(),
                                bytes,
                                sample: Sample {
                                    offset_ms: 0,
                                    topic: p.topic,
                                    payload,
                                },
                            };
                            match tx.try_send(incoming) {
                                Ok(()) => {}
                                Err(crossbeam_channel::TrySendError::Full(_)) => {
                                    ov.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(crossbeam_channel::TrySendError::Disconnected(_)) => break,
                            }
                        }
                        Ok(Err(e)) => {
                            connected = false;
                            *st.lock().unwrap() = format!("Retrying: {e}");
                            for _ in 0..10 {
                                if cancel.load(Ordering::Relaxed) {
                                    break;
                                }
                                thread::sleep(Duration::from_millis(100));
                            }
                        }
                        Err(RecvTimeoutError::Disconnected) => break,
                        _ => {}
                    }
                }
                if connected {
                    let _ = client.try_disconnect();
                    let _ = connection.recv_timeout(Duration::from_millis(100));
                }
                *st.lock().unwrap() = "Disconnected".into();
            })?;
        Ok(Self {
            rx,
            status,
            received,
            invalid,
            overflow,
            stop,
        })
    }
    pub fn status_text(&self) -> String {
        self.status.lock().unwrap().clone()
    }
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}
impl Drop for Capture {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Speed {
    RealTime,
    Ten,
    Hundred,
    Step,
}
impl Speed {
    pub const ALL: [Self; 4] = [Self::RealTime, Self::Ten, Self::Hundred, Self::Step];
    pub fn label(self) -> &'static str {
        match self {
            Self::RealTime => "1× real time",
            Self::Ten => "10×",
            Self::Hundred => "100×",
            Self::Step => "Step-by-step",
        }
    }
    pub fn factor(self) -> f64 {
        match self {
            Self::RealTime | Self::Step => 1.0,
            Self::Ten => 10.0,
            Self::Hundred => 100.0,
        }
    }
}

pub struct Replay {
    pub record: Arc<Mutex<ReplayRecord>>,
    cancel: Arc<AtomicBool>,
    step: Arc<AtomicU64>,
}
impl Replay {
    pub fn start(
        broker: &str,
        mut record: ReplayRecord,
        prepared: Prepared,
        speed: Speed,
        rebase: bool,
        emit_trace: bool,
    ) -> Result<Self> {
        let o = options(broker, "tl-replay")?;
        model::replay_topic(&record.id, "validate")?;
        ensure!(
            !prepared.samples.is_empty(),
            "Scenario contains no messages to replay."
        );
        record.total = prepared.samples.len();
        record.status = "Connecting".into();
        let record = Arc::new(Mutex::new(record));
        let cancel = Arc::new(AtomicBool::new(false));
        let step = Arc::new(AtomicU64::new(0));
        let (r, c, s) = (record.clone(), cancel.clone(), step.clone());
        thread::Builder::new()
            .name("telemetry-replay".into())
            .spawn(move || {
                let start = Instant::now();
                let info = r.lock().unwrap().clone();
                let run_id = info.id.clone();
                let mut trace = if emit_trace {
                    crate::runboard::Trace::begin(&info)
                } else {
                    None
                };
                let result = replay_loop(o, &run_id, &prepared.samples, speed, rebase, &r, &c, &s);
                let mut r = r.lock().unwrap();
                r.elapsed_ms = start.elapsed().as_millis() as u64;
                match result {
                    Ok(()) => {
                        r.status = "Completed".into();
                        r.detail = "All messages acknowledged by broker".into();
                    }
                    Err(e) if c.load(Ordering::Relaxed) => {
                        r.status = "Cancelled".into();
                        r.detail = e.to_string();
                    }
                    Err(e) => {
                        r.status = "Failed".into();
                        r.detail = e.to_string();
                    }
                }
                if let Some(t) = &mut trace {
                    t.finish(&r);
                }
            })?;
        Ok(Self {
            record,
            cancel,
            step,
        })
    }
    pub fn snapshot(&self) -> ReplayRecord {
        self.record.lock().unwrap().clone()
    }
    pub fn stop(&self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
    pub fn next(&self) {
        self.step.fetch_add(1, Ordering::Relaxed);
    }
    pub fn is_done(r: &ReplayRecord) -> bool {
        matches!(r.status.as_str(), "Completed" | "Cancelled" | "Failed")
    }
}
impl Drop for Replay {
    fn drop(&mut self) {
        self.stop();
    }
}

fn poll(conn: &mut Connection) -> Result<Option<Event>> {
    match conn.recv_timeout(Duration::from_millis(40)) {
        Ok(Ok(event)) => Ok(Some(event)),
        Ok(Err(e)) => bail!("MQTT connection: {e}"),
        Err(RecvTimeoutError::Timeout) => Ok(None),
        Err(RecvTimeoutError::Disconnected) => bail!("MQTT connection closed"),
    }
}
fn check_cancel(cancel: &AtomicBool) -> Result<()> {
    ensure!(!cancel.load(Ordering::Relaxed), "Replay cancelled");
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn replay_loop(
    o: MqttOptions,
    run: &str,
    samples: &[Sample],
    speed: Speed,
    rebase: bool,
    record: &Mutex<ReplayRecord>,
    cancel: &AtomicBool,
    step: &AtomicU64,
) -> Result<()> {
    let (client, mut connection) = Client::new(o, 8);
    // Do not cancel the initial connection future on short timer polls.
    // A broker can accept TCP before returning CONNACK.
    check_cancel(cancel)?;
    match connection.recv_timeout(Duration::from_secs(8)) {
        Ok(Ok(Event::Incoming(Packet::ConnAck(_)))) => {}
        Ok(Err(e)) => bail!("MQTT connection: {e}"),
        Err(RecvTimeoutError::Timeout) => bail!("Broker connection timed out."),
        _ => bail!("Broker did not acknowledge MQTT connection."),
    }
    check_cancel(cancel)?;
    let clock = Instant::now();
    let epoch = chrono::Utc::now().timestamp_millis();
    record.lock().unwrap().status = "Replaying".into();
    for sample in samples {
        let target = Duration::from_secs_f64(sample.offset_ms as f64 / 1000.0 / speed.factor());
        loop {
            check_cancel(cancel)?;
            if speed == Speed::Step {
                if step
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok()
                {
                    break;
                }
            } else if clock.elapsed() >= target {
                break;
            }
            let _ = poll(&mut connection)?;
        }
        let topic = model::replay_topic(run, &sample.topic)?;
        let payload = if rebase {
            model::rebase_payload(sample, epoch)
        } else {
            sample.payload.clone()
        };
        client.try_publish(
            topic,
            QoS::AtLeastOnce,
            false,
            serde_json::to_vec(&payload)?,
        )?;
        let deadline = Instant::now();
        loop {
            check_cancel(cancel)?;
            ensure!(
                deadline.elapsed() < Duration::from_secs(8),
                "Timed out waiting for broker acknowledgement; last message may have been delivered."
            );
            if matches!(
                poll(&mut connection)?,
                Some(Event::Incoming(Packet::PubAck(_)))
            ) {
                break;
            }
        }
        let mut r = record.lock().unwrap();
        r.sent += 1;
        r.elapsed_ms = clock.elapsed().as_millis() as u64;
    }
    let _ = client.try_disconnect();
    let _ = connection.recv_timeout(Duration::from_millis(80));
    Ok(())
}
