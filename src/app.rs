use eframe::egui::{self, Align, Color32, Frame, Layout, Margin, RichText, Stroke, Vec2};
use egui_plot::{Legend, Line, Plot, PlotPoints, VLine};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use telemetry_lab::{
    model::{self, FaultKind, FaultRule, Prepared, ReplayRecord, Sample, Scenario},
    mqtt::{Capture, Replay, Speed},
    runboard::{self, LinkedRun},
    store::{self, Store, Summary},
};

use industrial_egui_theme::colors::{
    AMBER, BG, BORDER, CYAN, GREEN, MUTED, NAV_SELECTED, NAV_SELECTED_BORDER, PANEL, RED, SURFACE, TEXT,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tab {
    Capture,
    Scenario,
    Replay,
    Library,
    Results,
}
impl Tab {
    const ALL: [Self; 5] = [
        Self::Capture,
        Self::Scenario,
        Self::Replay,
        Self::Library,
        Self::Results,
    ];
    fn title(self) -> &'static str {
        match self {
            Self::Capture => "Capture",
            Self::Scenario => "Scenario Builder",
            Self::Replay => "Replay",
            Self::Library => "Scenario Library",
            Self::Results => "Results",
        }
    }
    fn sub(self) -> &'static str {
        match self {
            Self::Capture => "Listen & record",
            Self::Scenario => "Author test faults",
            Self::Replay => "Publish test streams",
            Self::Library => "Reuse saved cases",
            Self::Results => "Review run outcomes",
        }
    }
}

struct Notice {
    text: String,
    good: bool,
}
pub struct Lab {
    tab: Tab,
    store: Store,
    db_warning: Option<String>,
    scenario: Scenario,
    prepared: Option<Prepared>,
    prepare_error: Option<String>,
    dirty: bool,
    field: String,
    chart_topic: String,
    library: Vec<Summary>,
    filter: String,
    confirm_delete: Option<String>,
    broker: String,
    subscription: String,
    capture: Option<Capture>,
    capture_epoch: Instant,
    recording: Option<Instant>,
    recorded: Vec<Sample>,
    recorded_bytes: usize,
    live: VecDeque<Sample>,
    capture_field: String,
    capture_topic: String,
    capture_name: String,
    notice: Option<Notice>,
    replay_broker: String,
    speed: Speed,
    rebase: bool,
    replay: Option<Replay>,
    current_replay: Option<ReplayRecord>,
    history: Vec<ReplayRecord>,
    selected: Option<String>,
    linked: Vec<LinkedRun>,
    result_assessment: String,
    result_notes: String,
    icon: Option<egui::TextureHandle>,
}
impl Lab {
    pub fn open() -> Self {
        match Store::open(&store::default_path()) {
            Ok(store) => Self::new(store, None),
            Err(e) => Self::new(
                Store::memory().expect("in-memory SQLite"),
                Some(format!(
                    "Database unavailable; changes are in memory only. {e}"
                )),
            ),
        }
    }
    fn new(store: Store, db_warning: Option<String>) -> Self {
        let scenario = model::demo();
        let prepared = model::prepare(&scenario).ok();
        let library = store.list().unwrap_or_default();
        let history = store.replays().unwrap_or_default();
        Self {
            tab: Tab::Scenario,
            store,
            db_warning,
            scenario,
            prepared,
            prepare_error: None,
            dirty: true,
            field: "vibration_mm_s".into(),
            chart_topic: "windfarm/WT-01/telemetry".into(),
            library,
            filter: String::new(),
            confirm_delete: None,
            broker: "localhost:1883".into(),
            subscription: "windfarm/#".into(),
            capture: None,
            capture_epoch: Instant::now(),
            recording: None,
            recorded: vec![],
            recorded_bytes: 0,
            live: VecDeque::new(),
            capture_field: String::new(),
            capture_topic: String::new(),
            capture_name: "Turbine recording".into(),
            notice: None,
            replay_broker: "localhost:1883".into(),
            speed: Speed::Ten,
            rebase: true,
            replay: None,
            current_replay: None,
            history,
            selected: None,
            linked: vec![],
            result_assessment: "Not assessed".into(),
            result_notes: String::new(),
            icon: None,
        }
    }
    fn tell(&mut self, msg: impl Into<String>, good: bool) {
        self.notice = Some(Notice {
            text: msg.into(),
            good,
        });
    }
    fn refresh_library(&mut self) {
        match self.store.list() {
            Ok(x) => self.library = x,
            Err(e) => self.tell(e.to_string(), false),
        }
    }
    fn refresh_history(&mut self) {
        match self.store.replays() {
            Ok(x) => self.history = x,
            Err(e) => self.tell(e.to_string(), false),
        }
    }
    fn prepare(&mut self) {
        match model::prepare(&self.scenario) {
            Ok(p) => {
                self.prepared = Some(p);
                self.prepare_error = None;
            }
            Err(e) => {
                self.prepared = None;
                self.prepare_error = Some(e.to_string());
            }
        }
    }
    fn load(&mut self, s: Scenario) {
        self.scenario = s;
        self.field = self
            .scenario
            .fields()
            .into_iter()
            .find(|k| k == "vibration_mm_s")
            .or_else(|| self.scenario.fields().into_iter().next())
            .unwrap_or_default();
        self.chart_topic = self
            .scenario
            .samples
            .first()
            .map(|s| s.topic.clone())
            .unwrap_or_default();
        self.prepare();
    }
    fn save_scenario(&mut self) {
        match self.store.save(&self.scenario) {
            Ok(()) => {
                self.dirty = false;
                self.refresh_library();
                self.tell("Scenario saved to the local library.", true);
            }
            Err(e) => self.tell(e.to_string(), false),
        }
    }
    fn capture_poll(&mut self) {
        let incoming: Vec<_> = self
            .capture
            .as_ref()
            .map(|c| c.rx.try_iter().take(512).collect())
            .unwrap_or_default();
        for inc in incoming {
            let mut sample = inc.sample;
            sample.offset_ms = inc
                .received
                .saturating_duration_since(self.capture_epoch)
                .as_millis() as u64;
            if self.capture_topic.is_empty() {
                self.capture_topic = sample.topic.clone();
            }
            if self.capture_field.is_empty() {
                self.capture_field = model::fields(std::iter::once(&sample))
                    .into_iter()
                    .next()
                    .unwrap_or_default();
            }
            self.live.push_back(sample.clone());
            if self.live.len() > 800 {
                self.live.pop_front();
            }
            if let Some(start) = self.recording {
                if inc.received < start {
                    continue;
                }
                sample.offset_ms = inc.received.duration_since(start).as_millis() as u64;
                if self.recorded.len() >= model::MAX_SAMPLES
                    || self.recorded_bytes.saturating_add(inc.bytes) > model::MAX_CAPTURE_BYTES
                    || sample.offset_ms > 86_400_000
                {
                    self.recording = None;
                    self.tell("Recording stopped at the safety limit. Use the recording in Scenario Builder.",false);
                } else {
                    self.recorded_bytes += inc.bytes;
                    self.recorded.push(sample);
                }
            }
        }
        if let Some(r) = self.replay.as_ref() {
            let record = r.snapshot();
            let done = Replay::is_done(&record);
            self.current_replay = Some(record.clone());
            if done {
                self.replay = None;
                match self.store.save_replay(&record) {
                    Ok(()) => {
                        self.refresh_history();
                        self.select_result(record.id.clone());
                        self.tell(
                            format!(
                                "Replay {} · {} / {} acknowledged",
                                record.status.to_lowercase(),
                                record.sent,
                                record.total
                            ),
                            record.status == "Completed",
                        );
                    }
                    Err(e) => self.tell(format!("Unable to save replay: {e}"), false),
                }
            }
        }
    }
    fn select_result(&mut self, id: String) {
        self.selected = Some(id.clone());
        if let Some(r) = self.history.iter().find(|r| r.id == id) {
            self.result_assessment = r.assessment.clone();
            self.result_notes = r.notes.clone();
        }
        self.linked = runboard::find_linked(&id);
    }
    fn start_replay(&mut self) {
        self.prepare();
        let Some(p) = self.prepared.clone() else {
            self.tell("Fix the scenario before replaying.", false);
            return;
        };
        let record = ReplayRecord {
            id: model::id(),
            scenario_id: self.scenario.id.clone(),
            scenario_name: self.scenario.name.clone(),
            started_at: model::now(),
            expected_outcome: self.scenario.expected_outcome.clone(),
            status: "Connecting".into(),
            total: p.samples.len(),
            sent: 0,
            elapsed_ms: 0,
            detail: String::new(),
            assessment: "Not assessed".into(),
            notes: String::new(),
            speed: self.speed.label().into(),
            rebase_timestamps: self.rebase,
        };
        if let Err(e) = self.store.snapshot_replay(&record, &self.scenario) {
            self.tell(format!("Cannot persist the replay input: {e}"), false);
            return;
        }
        match Replay::start(
            &self.replay_broker,
            record.clone(),
            p,
            self.speed,
            self.rebase,
            true,
        ) {
            Ok(worker) => {
                self.current_replay = Some(record.clone());
                self.replay = Some(worker);
                self.tell("Replay started on an isolated test topic.", true);
                self.refresh_history();
            }
            Err(e) => {
                let mut failed = record;
                failed.status = "Failed".into();
                failed.detail = e.to_string();
                let _ = self.store.save_replay(&failed);
                self.refresh_history();
                self.tell(e.to_string(), false);
            }
        }
    }
    fn icon(&mut self, ui: &egui::Ui) -> egui::TextureId {
        if self.icon.is_none() {
            let image = image::load_from_memory(include_bytes!("../assets/icon-256.png"))
                .expect("embedded icon")
                .to_rgba8();
            self.icon = Some(ui.ctx().load_texture(
                "app-brand",
                egui::ColorImage::from_rgba_unmultiplied(
                    [image.width() as usize, image.height() as usize],
                    image.as_raw(),
                ),
                egui::TextureOptions::LINEAR,
            ));
        }
        self.icon.as_ref().unwrap().id()
    }
    pub fn render(&mut self, ui: &mut egui::Ui) {
        self.capture_poll();
        if self.capture.is_some() || self.replay.is_some() {
            ui.ctx().request_repaint_after(Duration::from_millis(100));
        }
        let icon = self.icon(ui);
        egui::Panel::top("top")
            .exact_size(72.)
            .frame(
                Frame::new()
                    .fill(PANEL)
                    .inner_margin(Margin::symmetric(19, 10))
                    .stroke(Stroke::new(1., BORDER)),
            )
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    ui.image((icon, Vec2::splat(44.)));
                    ui.vertical(|ui| {
                        ui.label(RichText::new("Telemetry Lab").size(24.).strong());
                        ui.label(
                            RichText::new("Industrial scenario & replay workbench")
                                .size(12.)
                                .color(MUTED),
                        );
                    });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(format!("v{}", env!("CARGO_PKG_VERSION")))
                                .small()
                                .color(MUTED),
                        );
                        let (status, color) = if self.replay.is_some() {
                            ("Replay active", AMBER)
                        } else if self
                            .capture
                            .as_ref()
                            .is_some_and(|c| c.status_text() == "Connected")
                        {
                            ("MQTT connected", GREEN)
                        } else {
                            ("Local workspace", MUTED)
                        };
                        ui.label(RichText::new(format!("●  {status}")).color(color).strong());
                    });
                });
            });
        egui::Panel::left("nav")
            .exact_size(207.)
            .resizable(false)
            .frame(Frame::new().fill(PANEL).inner_margin(Margin::same(14)))
            .show(ui, |ui| {
                ui.add_space(10.);
                for t in Tab::ALL {
                    let selected = self.tab == t;
                    let title = RichText::new(t.title())
                        .size(15.)
                        .strong()
                        .color(if selected { CYAN } else { TEXT });
                    let response = ui.add_sized(
                        [ui.available_width(), 36.],
                        egui::Button::new(title)
                            .fill(if selected {
                                NAV_SELECTED
                            } else {
                                PANEL
                            })
                            .stroke(Stroke::new(
                                if selected { 1. } else { 0. },
                                if selected {
                                    NAV_SELECTED_BORDER
                                } else {
                                    PANEL
                                },
                            ))
                            .corner_radius(7),
                    );
                    if response.clicked() {
                        self.tab = t;
                        if t == Tab::Results {
                            self.refresh_history();
                            if self.selected.is_none()
                                && let Some(r) = self.history.first()
                            {
                                self.select_result(r.id.clone());
                            }
                        }
                    }
                    ui.label(RichText::new(t.sub()).size(11.).color(MUTED));
                    ui.add_space(7.);
                }
                ui.separator();
                ui.add_space(8.);
                ui.label(RichText::new("ACTIVE SCENARIO").small().color(MUTED));
                ui.label(RichText::new(&self.scenario.name).strong());
                ui.label(
                    RichText::new(format!(
                        "{} samples · {} faults",
                        self.scenario.samples.len(),
                        self.scenario.rules.len()
                    ))
                    .color(MUTED)
                    .small(),
                );
                if self.dirty {
                    ui.label(RichText::new("Unsaved changes").small().color(AMBER));
                }
                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                    ui.label(
                        RichText::new("Test streams only · MQTT 3.1.1")
                            .color(MUTED)
                            .small(),
                    );
                });
            });
        egui::CentralPanel::default()
            .frame(Frame::new().fill(BG).inner_margin(Margin::same(22)))
            .show(ui, |ui| {
                if let Some(msg) = &self.db_warning {
                    ui.label(RichText::new(msg).color(AMBER));
                }
                if let Some(n) = &self.notice {
                    let color = if n.good { GREEN } else { AMBER };
                    let mut close = false;
                    Frame::new()
                        .fill(PANEL)
                        .stroke(Stroke::new(1., color.gamma_multiply(0.5)))
                        .corner_radius(7)
                        .inner_margin(Margin::same(10))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(RichText::new(&n.text).color(color));
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    if ui.small_button("Dismiss").clicked() {
                                        close = true;
                                    }
                                });
                            });
                        });
                    if close {
                        self.notice = None;
                    }
                }
                egui::ScrollArea::vertical()
                    .id_salt(self.tab.title())
                    .auto_shrink([false, false])
                    .show(ui, |ui| match self.tab {
                        Tab::Capture => self.capture_ui(ui),
                        Tab::Scenario => self.scenario_ui(ui),
                        Tab::Replay => self.replay_ui(ui),
                        Tab::Library => self.library_ui(ui),
                        Tab::Results => self.results_ui(ui),
                    });
            });
    }
    fn capture_ui(&mut self, ui: &mut egui::Ui) {
        heading(
            ui,
            "Capture telemetry",
            "Connect to a local MQTT broker and record JSON sensor messages.",
        );
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.vertical(|ui| {
                    caption(ui, "BROKER");
                    ui.add_enabled(
                        self.capture.is_none(),
                        egui::TextEdit::singleline(&mut self.broker).desired_width(165.),
                    );
                });
                ui.vertical(|ui| {
                    caption(ui, "SUBSCRIPTION FILTER");
                    ui.add_enabled(
                        self.capture.is_none(),
                        egui::TextEdit::singleline(&mut self.subscription).desired_width(235.),
                    );
                });
                ui.add_space(6.);
                if self.capture.is_none() {
                    if primary(ui, "Connect").clicked() {
                        match Capture::connect(&self.broker, &self.subscription) {
                            Ok(c) => {
                                self.capture = Some(c);
                                self.capture_epoch = Instant::now();
                                self.live.clear();
                                self.capture_topic.clear();
                                self.capture_field.clear();
                            }
                            Err(e) => self.tell(e.to_string(), false),
                        }
                    }
                } else if ui.button("Disconnect").clicked() {
                    self.capture = None;
                    self.recording = None;
                }
            });
            if let Some(c) = &self.capture {
                ui.label(
                    RichText::new(c.status_text()).color(if c.status_text() == "Connected" {
                        GREEN
                    } else {
                        AMBER
                    }),
                );
            } else {
                ui.label(
                    RichText::new("Not connected · plain MQTT, trusted local networks only")
                        .color(MUTED),
                );
            }
        });
        ui.add_space(5.);
        let (received, invalid, overflow) = self
            .capture
            .as_ref()
            .map(|c| {
                (
                    c.received.load(Ordering::Relaxed),
                    c.invalid.load(Ordering::Relaxed),
                    c.overflow.load(Ordering::Relaxed),
                )
            })
            .unwrap_or_default();
        metrics(
            ui,
            &[
                ("RECEIVED", received.to_string(), CYAN),
                ("RECORDED", self.recorded.len().to_string(), GREEN),
                ("INVALID", invalid.to_string(), AMBER),
                ("QUEUE DROPS", overflow.to_string(), AMBER),
            ],
        );
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("Live signal").strong().size(17.));
                let topics = topics(self.live.iter());
                combo(ui, "cap-topic", &mut self.capture_topic, &topics);
                let fields =
                    model::fields(self.live.iter().filter(|s| s.topic == self.capture_topic));
                ensure_selection(&mut self.capture_field, &fields);
                combo(ui, "cap-field", &mut self.capture_field, &fields);
            });
            if self.live.is_empty() {
                empty(
                    ui,
                    "Waiting for telemetry",
                    "Start your turbine simulator with MQTT enabled, or create a scenario from the built-in demo.",
                );
            } else {
                plot(
                    ui,
                    "live-chart",
                    &self.capture_field,
                    &self.capture_topic,
                    self.live.iter(),
                    None,
                    &[],
                    245.,
                );
            }
            if let Some(s) = self.live.back() {
                egui::CollapsingHeader::new("Latest JSON message").show(ui, |ui| {
                    ui.label(RichText::new(&s.topic).color(CYAN).monospace());
                    ui.label(
                        RichText::new(serde_json::to_string_pretty(&s.payload).unwrap_or_default())
                            .monospace(),
                    );
                });
            }
        });
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("Recording").strong().size(17.));
                ui.label(
                    RichText::new(if self.recording.is_some() {
                        "●  Recording"
                    } else {
                        "○  Stopped"
                    })
                    .color(if self.recording.is_some() { RED } else { MUTED }),
                );
                if self.recording.is_some() {
                    if ui.button("Stop recording").clicked() {
                        self.recording = None;
                    }
                } else {
                    if ui
                        .add_enabled(
                            self.capture.is_some() && self.recorded.is_empty(),
                            egui::Button::new("Start recording").fill(SURFACE),
                        )
                        .clicked()
                    {
                        self.recording = Some(Instant::now());
                    }
                    if ui
                        .add_enabled(
                            !self.recorded.is_empty(),
                            egui::Button::new("Clear recording"),
                        )
                        .clicked()
                    {
                        self.recorded.clear();
                        self.recorded_bytes = 0;
                    }
                }
            });
            ui.horizontal(|ui| {
                ui.label("Name");
                ui.text_edit_singleline(&mut self.capture_name);
                if ui
                    .add_enabled(
                        !self.recorded.is_empty() && self.recording.is_none(),
                        egui::Button::new("Use in builder"),
                    )
                    .clicked()
                {
                    let mut samples = self.recorded.clone();
                    let first = samples.first().map_or(0, |s| s.offset_ms);
                    for s in &mut samples {
                        s.offset_ms -= first;
                    }
                    let s = Scenario::new(self.capture_name.clone(), samples);
                    self.load(s);
                    self.dirty = true;
                    self.tab = Tab::Scenario;
                }
            });
            ui.label(RichText::new("Limits: 50,000 messages / 64 MiB. Starting a new recording requires clearing the previous one.").color(MUTED).small());
        });
    }
    fn scenario_ui(&mut self, ui: &mut egui::Ui) {
        heading(
            ui,
            "Scenario Builder",
            "Define reproducible faults, compare against the captured baseline and save the test case.",
        );
        let mut changed = false;
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.vertical(|ui| {
                    caption(ui, "SCENARIO NAME");
                    changed |= ui
                        .add(
                            egui::TextEdit::singleline(&mut self.scenario.name).desired_width(330.),
                        )
                        .changed();
                });
                if primary(ui, "Save scenario").clicked() {
                    self.save_scenario();
                }
                if ui
                    .button("Load demo")
                    .on_hover_text("Replace active draft with a fresh synthetic turbine fixture")
                    .clicked()
                {
                    self.load(model::demo());
                    self.dirty = true;
                }
            });
            caption(ui, "EXPECTED AGENT OUTCOME");
            changed |= ui
                .add(
                    egui::TextEdit::multiline(&mut self.scenario.expected_outcome)
                        .desired_rows(2)
                        .desired_width(f32::INFINITY),
                )
                .changed();
            ui.label(
                RichText::new(
                    "Expected outcome is stored separately and never published in MQTT payloads.",
                )
                .small()
                .color(MUTED),
            );
        });
        let (affected, dropped) = self
            .prepared
            .as_ref()
            .map(|p| (p.affected, p.dropped))
            .unwrap_or_default();
        metrics(
            ui,
            &[
                (
                    "BASELINE",
                    format!("{} samples", self.scenario.samples.len()),
                    CYAN,
                ),
                (
                    "DURATION",
                    format!("{:.1} s", self.scenario.duration_s()),
                    TEXT,
                ),
                ("MODIFIED", affected.to_string(), AMBER),
                ("DROPPED", dropped.to_string(), RED),
            ],
        );
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("Signal comparison").strong().size(17.));
                let ts = topics(self.scenario.samples.iter());
                combo(ui, "scenario-topic", &mut self.chart_topic, &ts);
                let fields = model::fields(
                    self.scenario
                        .samples
                        .iter()
                        .filter(|s| s.topic == self.chart_topic),
                );
                ensure_selection(&mut self.field, &fields);
                combo(ui, "scenario-field", &mut self.field, &fields);
            });
            if let Some(p) = &self.prepared {
                plot(
                    ui,
                    "scenario-chart",
                    &self.field,
                    &self.chart_topic,
                    self.scenario.samples.iter(),
                    Some(&p.samples),
                    &self.scenario.rules,
                    260.,
                );
                ui.horizontal(|ui| {
                    ui.label(RichText::new("● Baseline").color(CYAN));
                    ui.label(RichText::new("● Fault scenario").color(AMBER));
                    ui.label(
                        RichText::new("Dashed markers: fault starts")
                            .color(MUTED)
                            .small(),
                    );
                });
            } else {
                empty(
                    ui,
                    "No valid preview",
                    self.prepare_error
                        .as_deref()
                        .unwrap_or("Edit the fault configuration."),
                );
            }
        });
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("Fault rules").strong().size(17.));
                if ui
                    .add_enabled(
                        self.scenario.rules.len() < model::MAX_RULES,
                        egui::Button::new("+ Add fault"),
                    )
                    .clicked()
                {
                    self.scenario.rules.push(FaultRule::new(self.field.clone()));
                    changed = true;
                }
                if self.scenario.rules.is_empty() {
                    ui.label(RichText::new("Normal baseline · no injected faults").color(MUTED));
                }
            });
            let fields = self.scenario.fields();
            let ts = topics(self.scenario.samples.iter());
            let mut remove = None;
            for (idx, r) in self.scenario.rules.iter_mut().enumerate() {
                ui.push_id(idx, |ui| {
                    Frame::new()
                        .fill(SURFACE)
                        .corner_radius(8)
                        .inner_margin(Margin::same(10))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(
                                    RichText::new(format!("Fault {}", idx + 1))
                                        .strong()
                                        .color(AMBER),
                                );
                                egui::ComboBox::from_id_salt("kind")
                                    .selected_text(r.kind.label())
                                    .show_ui(ui, |ui| {
                                        for kind in FaultKind::ALL {
                                            changed |= ui
                                                .selectable_value(&mut r.kind, kind, kind.label())
                                                .changed();
                                        }
                                    });
                                if r.kind != FaultKind::Drop {
                                    changed |= combo(ui, "field", &mut r.field, &fields);
                                }
                                let mut t = vec![String::new()];
                                t.extend(ts.iter().cloned());
                                egui::ComboBox::from_id_salt("filter")
                                    .selected_text(if r.topic.is_empty() {
                                        "All topics"
                                    } else {
                                        &r.topic
                                    })
                                    .show_ui(ui, |ui| {
                                        for v in &t {
                                            changed |= ui
                                                .selectable_value(
                                                    &mut r.topic,
                                                    v.clone(),
                                                    if v.is_empty() { "All topics" } else { v },
                                                )
                                                .changed();
                                        }
                                    });
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    if ui.small_button("Remove").clicked() {
                                        remove = Some(idx);
                                    }
                                });
                            });
                            ui.horizontal_wrapped(|ui| {
                                ui.label("Start (s)");
                                changed |= ui
                                    .add(
                                        egui::DragValue::new(&mut r.start_s)
                                            .range(0.0..=86400.0)
                                            .speed(0.5),
                                    )
                                    .changed();
                                ui.label("Duration (s, 0=end)");
                                changed |= ui
                                    .add(
                                        egui::DragValue::new(&mut r.duration_s)
                                            .range(0.0..=86400.0)
                                            .speed(0.5),
                                    )
                                    .changed();
                                if r.kind != FaultKind::Freeze {
                                    ui.label("Magnitude");
                                    changed |= ui
                                        .add(egui::DragValue::new(&mut r.magnitude).speed(0.05))
                                        .changed();
                                }
                                if r.kind == FaultKind::Noise {
                                    ui.label("Seed");
                                    changed |= ui.add(egui::DragValue::new(&mut r.seed)).changed();
                                }
                            });
                            ui.label(RichText::new(r.kind.explanation()).color(MUTED).small());
                        });
                });
            }
            if let Some(i) = remove {
                self.scenario.rules.remove(i);
                changed = true;
            }
        });
        if changed {
            self.dirty = true;
            self.prepare();
        }
        ui.horizontal(|ui| {
            if primary(ui, "Continue to replay").clicked() {
                self.tab = Tab::Replay;
            }
            if ui.button("Export scenario JSON").clicked() {
                self.export(false);
            }
            if ui.button("Export prepared CSV").clicked() {
                self.export(true);
            }
        });
    }
    fn export(&mut self, csv: bool) {
        let ext = if csv { "csv" } else { "json" };
        if let Some(path) = rfd::FileDialog::new()
            .add_filter(ext, &[ext])
            .set_file_name(format!("telemetry-scenario.{ext}"))
            .save_file()
        {
            let result = if csv {
                store::export_csv(&path, &self.scenario)
            } else {
                store::export_json(&path, &self.scenario)
            };
            match result {
                Ok(()) => self.tell(format!("Exported {}", path.display()), true),
                Err(e) => self.tell(e.to_string(), false),
            }
        }
    }
    fn replay_ui(&mut self, ui: &mut egui::Ui) {
        heading(
            ui,
            "Replay",
            "Publish the prepared scenario to an isolated MQTT test topic. Nothing is sent to the original equipment topic.",
        );
        let running = self.replay.is_some();
        card(ui, |ui| {
            ui.label(RichText::new(&self.scenario.name).size(19.).strong());
            ui.label(
                RichText::new(format!(
                    "{} prepared messages · {:.1} seconds of source time",
                    self.prepared.as_ref().map_or(0, |p| p.samples.len()),
                    self.scenario.duration_s()
                ))
                .color(MUTED),
            );
            ui.separator();
            ui.add_enabled_ui(!running, |ui| {
                ui.horizontal(|ui| {
                    ui.vertical(|ui| {
                        caption(ui, "BROKER");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.replay_broker).desired_width(220.),
                        );
                    });
                    ui.vertical(|ui| {
                        caption(ui, "REPLAY SPEED");
                        egui::ComboBox::from_id_salt("speed")
                            .selected_text(self.speed.label())
                            .show_ui(ui, |ui| {
                                for s in Speed::ALL {
                                    ui.selectable_value(&mut self.speed, s, s.label());
                                }
                            });
                    });
                });
                ui.checkbox(
                    &mut self.rebase,
                    "Rebase existing ts / ts_ms to replay start (preserve source-time spacing)",
                );
            });
            caption(ui, "SUBSCRIBE YOUR TEST AGENT TO");
            ui.horizontal(|ui| {
                let topic = "telemetry-lab/replay/#";
                ui.label(RichText::new(topic).monospace().color(CYAN));
                if ui.small_button("Copy").clicked() {
                    ui.ctx().copy_text(topic.to_owned());
                }
            });
            ui.label(RichText::new("Each run gets a unique ID. QoS 1 acknowledgements confirm broker receipt, not downstream processing.").small().color(MUTED));
            ui.horizontal(|ui| {
                if !running {
                    if ui
                        .add_enabled(
                            self.prepared
                                .as_ref()
                                .is_some_and(|p| !p.samples.is_empty()),
                            egui::Button::new(RichText::new("Start replay").strong().color(BG))
                                .fill(CYAN),
                        )
                        .clicked()
                    {
                        self.start_replay();
                    }
                } else {
                    if self.speed == Speed::Step
                        && ui.button("Publish next").clicked()
                        && let Some(r) = &self.replay
                    {
                        r.next();
                    }
                    if ui.button("Cancel replay").clicked()
                        && let Some(r) = &self.replay
                    {
                        r.stop();
                    }
                }
            });
        });
        if let Some(r) = &self.current_replay {
            card(ui, |ui| {
                let color = match r.status.as_str() {
                    "Completed" => GREEN,
                    "Failed" => RED,
                    "Cancelled" => AMBER,
                    _ => CYAN,
                };
                ui.horizontal(|ui| {
                    ui.label(RichText::new(&r.status).size(20.).strong().color(color));
                    ui.label(RichText::new(&r.scenario_name).color(MUTED));
                });
                let progress = if r.total == 0 {
                    0.
                } else {
                    r.sent as f32 / r.total as f32
                };
                ui.add(
                    egui::ProgressBar::new(progress)
                        .desired_width(ui.available_width())
                        .fill(color)
                        .text(format!("{} / {} acknowledged", r.sent, r.total)),
                );
                ui.label(
                    RichText::new(format!("Elapsed {:.1}s", r.elapsed_ms as f64 / 1000.))
                        .color(MUTED),
                );
                ui.label(RichText::new(&r.detail).color(MUTED));
                let topic = format!("telemetry-lab/replay/{}/#", r.id);
                ui.horizontal(|ui| {
                    ui.label(RichText::new(&topic).monospace().color(CYAN));
                    if ui.small_button("Copy").clicked() {
                        ui.ctx().copy_text(topic);
                    }
                });
                if Replay::is_done(r) && ui.button("View replay results").clicked() {
                    self.tab = Tab::Results;
                }
            });
        } else {
            card(ui, |ui| {
                empty(
                    ui,
                    "Ready for replay",
                    "Start a local broker, subscribe the maintenance agent to the test prefix, and run the scenario.",
                )
            });
        }
    }
    fn library_ui(&mut self, ui: &mut egui::Ui) {
        heading(
            ui,
            "Scenario Library",
            "Manage reusable ground-truth test cases in your local SQLite library.",
        );
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut self.filter)
                        .hint_text("Filter scenarios…")
                        .desired_width(270.),
                );
                if primary(ui, "Import JSON").clicked()
                    && let Some(path) = rfd::FileDialog::new()
                        .add_filter("Scenario JSON", &["json"])
                        .pick_file()
                {
                    match store::import(&path) {
                        Ok(mut s) => {
                            s.id = model::id();
                            self.load(s);
                            self.dirty = true;
                            self.save_scenario();
                            self.tab = Tab::Scenario;
                        }
                        Err(e) => self.tell(e.to_string(), false),
                    }
                }
                if ui.button("Save active scenario").clicked() {
                    self.save_scenario();
                }
                if ui.button("Refresh").clicked() {
                    self.refresh_library();
                }
            });
            ui.separator();
            if self.library.is_empty() {
                empty(
                    ui,
                    "No saved scenarios",
                    "Save the active demo or record telemetry from Capture.",
                );
            }
            let mut open = None;
            let mut delete = None;
            let mut duplicate = None;
            let needle = self.filter.to_lowercase();
            for item in self
                .library
                .iter()
                .filter(|x| x.name.to_lowercase().contains(&needle))
            {
                Frame::new()
                    .fill(SURFACE)
                    .corner_radius(7)
                    .inner_margin(Margin::same(12))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                ui.label(RichText::new(&item.name).strong().size(16.));
                                ui.label(
                                    RichText::new(format!(
                                        "{} messages · {:.1}s · {} faults",
                                        item.count, item.duration_s, item.rules
                                    ))
                                    .small()
                                    .color(MUTED),
                                );
                                ui.label(
                                    RichText::new(format!("Updated {}", item.updated))
                                        .size(11.)
                                        .color(MUTED),
                                );
                            });
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if self.confirm_delete.as_deref() == Some(&item.id) {
                                    if ui
                                        .button(RichText::new("Confirm delete").color(RED))
                                        .clicked()
                                    {
                                        delete = Some(item.id.clone());
                                    }
                                    if ui.button("Cancel").clicked() {
                                        self.confirm_delete = None;
                                    }
                                } else if ui.button("Delete").clicked() {
                                    self.confirm_delete = Some(item.id.clone());
                                }
                                if ui.button("Duplicate").clicked() {
                                    duplicate = Some(item.id.clone());
                                }
                                if primary(ui, "Open").clicked() {
                                    open = Some(item.id.clone());
                                }
                            });
                        });
                    });
            }
            if let Some(id) = open.or(duplicate.clone()) {
                match self.store.load(&id) {
                    Ok(mut s) => {
                        let dupe = duplicate.is_some();
                        if dupe {
                            s.id = model::id();
                            s.name = format!("{} (copy)", s.name);
                        }
                        self.load(s);
                        self.dirty = dupe;
                        self.tab = Tab::Scenario;
                    }
                    Err(e) => self.tell(e.to_string(), false),
                }
            }
            if let Some(id) = delete {
                match self.store.delete(&id) {
                    Ok(()) => {
                        self.confirm_delete = None;
                        self.refresh_library();
                        self.tell("Scenario deleted.", true);
                    }
                    Err(e) => self.tell(e.to_string(), false),
                }
            }
        });
    }
    fn results_ui(&mut self, ui: &mut egui::Ui) {
        heading(
            ui,
            "Results",
            "Review transport delivery, link investigation runs and record human assessments.",
        );
        let completed = self
            .history
            .iter()
            .filter(|r| r.status == "Completed")
            .count();
        let assessed = self
            .history
            .iter()
            .filter(|r| r.assessment != "Not assessed")
            .count();
        metrics(
            ui,
            &[
                ("REPLAYS", self.history.len().to_string(), CYAN),
                ("COMPLETED", completed.to_string(), GREEN),
                ("ASSESSED", assessed.to_string(), AMBER),
            ],
        );
        card(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new("Replay history").strong().size(17.));
                if ui.button("Refresh").clicked() {
                    self.refresh_history();
                }
            });
            if self.history.is_empty() {
                empty(
                    ui,
                    "No replay runs yet",
                    "Complete a replay to inspect the transport outcome here.",
                );
            }
            let mut select = None;
            egui::ScrollArea::vertical()
                .max_height(245.)
                .id_salt("history-list")
                .show(ui, |ui| {
                    for r in &self.history {
                        let status = if r.status == "Connecting" && self.replay.is_none() {
                            "Interrupted / unknown"
                        } else {
                            &r.status
                        };
                        let color = if status == "Completed" {
                            GREEN
                        } else if status == "Failed" {
                            RED
                        } else {
                            AMBER
                        };
                        ui.horizontal(|ui| {
                            if ui
                                .selectable_label(
                                    self.selected.as_deref() == Some(&r.id),
                                    &r.scenario_name,
                                )
                                .clicked()
                            {
                                select = Some(r.id.clone());
                            }
                            ui.label(RichText::new(status).small().color(color));
                            ui.label(
                                RichText::new(format!("{} / {} · {}", r.sent, r.total, r.speed))
                                    .small()
                                    .color(MUTED),
                            );
                        });
                    }
                });
            if let Some(id) = select {
                self.select_result(id);
            }
        });
        if let Some(r) = self
            .history
            .iter()
            .find(|r| self.selected.as_deref() == Some(&r.id))
            .cloned()
        {
            card(ui, |ui| {
                ui.label(RichText::new(&r.scenario_name).strong().size(18.));
                ui.label(
                    RichText::new(format!("{} · {}", r.started_at, r.id))
                        .monospace()
                        .color(MUTED)
                        .small(),
                );
                ui.label(
                    RichText::new(format!("Broker acknowledgements: {} / {}", r.sent, r.total))
                        .color(CYAN),
                );
                if !r.detail.is_empty() {
                    ui.label(&r.detail);
                }
                ui.horizontal_wrapped(|ui| {
                    if ui.button("Export exact input JSON").clicked() {
                        match self.store.replay_input(&r.id) {
                            Ok(scenario) => {
                                if let Some(path) = rfd::FileDialog::new()
                                    .add_filter("Scenario JSON", &["json"])
                                    .set_file_name("replay-input.json")
                                    .save_file()
                                {
                                    match store::export_json(&path, &scenario) {
                                        Ok(()) => {
                                            self.tell(format!("Exported {}", path.display()), true)
                                        }
                                        Err(e) => self.tell(e.to_string(), false),
                                    }
                                }
                            }
                            Err(e) => self.tell(format!("Replay input unavailable: {e}"), false),
                        }
                    }
                    if ui.button("Copy replay ID").clicked() {
                        ui.ctx().copy_text(r.id.clone());
                    }
                    ui.label(
                        RichText::new(if r.rebase_timestamps {
                            "Timestamps rebased"
                        } else {
                            "Original timestamps"
                        })
                        .small()
                        .color(MUTED),
                    );
                });
                caption(ui, "EXPECTED OUTCOME (GROUND TRUTH)");
                ui.label(if r.expected_outcome.is_empty() {
                    "Not specified"
                } else {
                    &r.expected_outcome
                });
                ui.separator();
                ui.horizontal(|ui| {
                    ui.label("Human assessment");
                    egui::ComboBox::from_id_salt("assessment")
                        .selected_text(&self.result_assessment)
                        .show_ui(ui, |ui| {
                            for option in [
                                "Not assessed",
                                "Met expected outcome",
                                "Missed anomaly",
                                "False positive",
                                "Incorrect investigation",
                                "Other issue",
                            ] {
                                ui.selectable_value(
                                    &mut self.result_assessment,
                                    option.to_owned(),
                                    option,
                                );
                            }
                        });
                });
                ui.add(
                    egui::TextEdit::multiline(&mut self.result_notes)
                        .hint_text("Notes or confirmed diagnosis…")
                        .desired_rows(3)
                        .desired_width(f32::INFINITY),
                );
                if primary(ui, "Save assessment").clicked() {
                    let mut r = r.clone();
                    r.assessment = self.result_assessment.clone();
                    r.notes = self.result_notes.clone();
                    match self.store.save_replay(&r) {
                        Ok(()) => {
                            self.refresh_history();
                            self.tell("Human assessment saved.", true);
                        }
                        Err(e) => self.tell(e.to_string(), false),
                    }
                }
            });
            card(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("Correlated Runboard runs").strong().size(17.));
                    if ui.button("Refresh links").clicked() {
                        self.linked = runboard::find_linked(&r.id);
                    }
                });
                ui.label(RichText::new("Agent run.start events with attrs.replay_id matching this replay appear here. A completed transport replay does not prove diagnosis accuracy.").color(MUTED).small());
                if self.linked.is_empty() {
                    ui.label(RichText::new("No linked traces found yet.").color(MUTED));
                }
                for l in &self.linked {
                    ui.horizontal_wrapped(|ui| {
                        ui.label(RichText::new(&l.solution).color(CYAN).strong());
                        ui.label(&l.outcome);
                        if ui.small_button("Copy trace path").clicked() {
                            ui.ctx().copy_text(l.path.to_string_lossy().to_string());
                        }
                    });
                    ui.label(RichText::new(&l.id).monospace().small().color(MUTED));
                }
            });
        }
    }
}

impl eframe::App for Lab {
    fn ui(&mut self, ui: &mut egui::Ui, _: &mut eframe::Frame) {
        self.render(ui);
    }
}
fn heading(ui: &mut egui::Ui, title: &str, description: &str) {
    ui.label(RichText::new(title).size(29.).strong());
    ui.label(RichText::new(description).color(MUTED).size(14.));
    ui.add_space(6.);
}
fn caption(ui: &mut egui::Ui, text: &str) {
    ui.label(RichText::new(text).small().color(MUTED).strong());
}
fn primary(ui: &mut egui::Ui, text: &str) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(text).strong().color(BG))
            .fill(CYAN)
            .stroke(Stroke::NONE)
            .corner_radius(6),
    )
}
fn card(ui: &mut egui::Ui, body: impl FnOnce(&mut egui::Ui)) {
    Frame::new()
        .fill(PANEL)
        .stroke(Stroke::new(1., BORDER))
        .corner_radius(10)
        .inner_margin(Margin::same(15))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            body(ui);
        });
    ui.add_space(5.);
}
fn metrics(ui: &mut egui::Ui, items: &[(&str, String, Color32)]) {
    ui.columns(items.len(), |cols| {
        for (ui, (label, value, color)) in cols.iter_mut().zip(items) {
            Frame::new()
                .fill(PANEL)
                .stroke(Stroke::new(1., BORDER))
                .corner_radius(9)
                .inner_margin(Margin::same(13))
                .show(ui, |ui| {
                    ui.set_min_width(ui.available_width());
                    caption(ui, label);
                    ui.label(RichText::new(value).color(*color).size(23.).strong());
                });
        }
    });
    ui.add_space(6.);
}
fn empty(ui: &mut egui::Ui, title: &str, body: &str) {
    ui.add_space(18.);
    ui.vertical_centered(|ui| {
        ui.label(RichText::new(title).strong().size(18.));
        ui.label(RichText::new(body).color(MUTED));
    });
    ui.add_space(18.);
}
fn topics<'a>(samples: impl Iterator<Item = &'a Sample>) -> Vec<String> {
    samples
        .map(|s| s.topic.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
fn ensure_selection(value: &mut String, options: &[String]) {
    if !options.contains(value) {
        *value = options.first().cloned().unwrap_or_default();
    }
}
fn combo(ui: &mut egui::Ui, id: &str, value: &mut String, options: &[String]) -> bool {
    let mut changed = false;
    egui::ComboBox::from_id_salt(id)
        .selected_text(if value.is_empty() {
            "Select…"
        } else {
            value.as_str()
        })
        .show_ui(ui, |ui| {
            for option in options {
                changed |= ui.selectable_value(value, option.clone(), option).changed();
            }
        });
    changed
}
fn series<'a>(
    samples: impl Iterator<Item = &'a Sample>,
    field: &str,
    topic: &str,
) -> Vec<[f64; 2]> {
    let points: Vec<_> = samples
        .filter(|s| s.topic == topic)
        .filter_map(|s| Some([s.offset_ms as f64 / 1000., s.payload.get(field)?.as_f64()?]))
        .collect();
    if points.len() <= 3500 {
        return points;
    }
    // Preserve min/max excursions in each bucket, including short spikes.
    let width = points.len().div_ceil(1750);
    let mut reduced = Vec::with_capacity(3500);
    for bucket in points.chunks(width) {
        let min = bucket.iter().min_by(|a, b| a[1].total_cmp(&b[1])).unwrap();
        let max = bucket.iter().max_by(|a, b| a[1].total_cmp(&b[1])).unwrap();
        if min[0] <= max[0] {
            reduced.push(*min);
            if min != max {
                reduced.push(*max);
            }
        } else {
            reduced.push(*max);
            reduced.push(*min);
        }
    }
    reduced
}
#[allow(clippy::too_many_arguments)]
fn plot<'a>(
    ui: &mut egui::Ui,
    id: &str,
    field: &str,
    topic: &str,
    base: impl Iterator<Item = &'a Sample>,
    after: Option<&[Sample]>,
    rules: &[FaultRule],
    height: f32,
) {
    let base = series(base, field, topic);
    Plot::new(id)
        .height(height)
        .legend(Legend::default())
        .x_axis_label("Time (s)")
        .y_axis_label(field)
        .show(ui, |p| {
            p.line(
                Line::new("Baseline", PlotPoints::from(base))
                    .color(CYAN)
                    .width(1.8),
            );
            if let Some(after) = after {
                p.line(
                    Line::new(
                        "Fault scenario",
                        PlotPoints::from(series(after.iter(), field, topic)),
                    )
                    .color(AMBER)
                    .width(2.),
                );
            }
            for r in rules
                .iter()
                .filter(|r| r.topic.is_empty() || r.topic == topic)
            {
                p.vline(
                    VLine::new("Fault starts", r.start_s)
                        .color(AMBER.gamma_multiply(0.6))
                        .style(egui_plot::LineStyle::Dashed { length: 5. }),
                );
            }
        });
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_tabs_draw_headlessly() {
        let ctx = egui::Context::default();
        industrial_egui_theme::apply(&ctx);
        let mut app = Lab::new(Store::memory().unwrap(), None);
        app.store.save(&app.scenario).unwrap();
        app.refresh_library();
        for tab in Tab::ALL {
            app.tab = tab;
            let input = egui::RawInput {
                screen_rect: Some(egui::Rect::from_min_size(
                    egui::Pos2::ZERO,
                    Vec2::new(1320., 900.),
                )),
                ..Default::default()
            };
            let mut output = ctx.run_ui(input, |ui| app.render(ui));
            assert!(!output.shapes.is_empty());
            output.textures_delta.clear();
        }
    }
}
