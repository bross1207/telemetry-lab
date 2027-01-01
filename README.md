# Telemetry Lab

A native Rust desktop workbench for capturing, constructing and replaying industrial telemetry scenarios. It is designed to exercise a maintenance agent's anomaly detection, evidence gathering and recommendations against repeatable, labeled test inputs, without adding complexity to the equipment simulator.

<img src="assets/icon-256.png" width="96" alt="Telemetry Lab app icon">

## Download for macOS

**[Download Telemetry Lab 0.1.6 (.dmg)](https://github.com/bross1207/telemetry-lab/releases/latest/download/Telemetry-Lab-0.1.6.dmg)** — Apple silicon (arm64).

Open the DMG, drag **Telemetry Lab.app** into Applications, and launch it. No Rust toolchain is required. For the newest available version or release notes, visit [GitHub Releases](https://github.com/bross1207/telemetry-lab/releases/latest).

Built with **egui**, **rumqttc**, **SQLite** and **egui_plot**. The first launch opens a synthetic three-minute WT-01 bearing-degradation scenario; no broker, cloud account or model is needed to explore it. All persistence is local, with optional Runboard trace integration.

![Scenario Builder with baseline vibration and a gradual bearing-degradation fault](docs/screenshots/scenario-builder.png)

*Scenario Builder: compare the original vibration signal (cyan) with a gradually increasing fault (amber). The built-in WT-01 fixture contains 181 readings spanning three minutes; fault rules modify 150 readings while preserving the original baseline.*

[See all application views](#screenshots) · [Build and run](#build-and-run) · [Maintenance agent integration](#maintenance-agent--runboard-integration)


## Build and run

The source build requires the sibling `industrial-egui-theme` crate; see [Shared desktop theme](#shared-desktop-theme).

```sh
cargo run --release
cargo test
```

Requires a Rust version supporting the Rust 2024 edition and the pinned dependencies. Network access to crates.io may be needed for the first build on another machine. The app was developed on Apple silicon macOS.

## Start with the wind turbine simulator

In a terminal, install and start Mosquitto if it is not already installed:

```sh
brew install mosquitto
brew services start mosquitto
```

Then start the existing simulator:

```sh
cd ~/dev/turbine-monitor
cargo run --release -- --mqtt localhost:1883
```

The default topic is `windfarm/WT-01/telemetry`.

1. In **Capture**, connect to `localhost:1883` using the filter `windfarm/#`.
2. Select a source topic and numeric field. Start recording, wait for a useful baseline, then stop. **Use in builder** copies the recording into a scenario; its offsets are normalized to the first captured message.
3. In **Scenario Builder**, name the scenario and write the expected agent behavior. Select numeric fields and add one or more fault rules. The comparison chart displays the untouched baseline (cyan) and prepared scenario (amber), with markers where faults start.
4. Save it to the **Scenario Library**.
5. In **Replay**, select a speed and broker, then start replay. The application **never publishes to the original source topic**.
6. In **Results**, review how many messages the broker acknowledged, correlate the maintenance agent's Runboard traces, and grade the actual agent outcome if one is available.

For a broker-free demo, open Scenario Builder and click **Load demo**. The included baseline and expected outcome are synthetic; saving is explicit. Save valuable changes before replacing a draft through Load demo, Open, Import, or Use in builder.

### Replay subscription

A test subscriber can listen before starting a replay:

```sh
mosquitto_sub -h localhost -t 'telemetry-lab/replay/#' -v
```

For each replay, Telemetry Lab creates a unique ID and publishes on:

```text
telemetry-lab/replay/<replay_id>/<original_topic>
```

For example, the original turbine topic becomes
`telemetry-lab/replay/<id>/windfarm/WT-01/telemetry`. The replay ID is shown in the UI and can be copied. There is no retained publish, and the replay publisher uses QoS 1 with one acknowledgement in flight. A broker acknowledgement confirms receipt by the broker, not execution by a consumer. MQTT QoS 1 can deliver duplicates; the consuming agent should deduplicate.

Replay can run at 1×, 10×, 100× or one message per click. Speeds are a scheduling target, not a throughput guarantee: acknowledgements, network latency, and timer granularity can slow compressed replays. A failed connection or acknowledgement aborts the run; there is no hidden retry after partial delivery. The last unacknowledged message may still have reached the broker.

## The five views

| View | What it does |
|---|---|
| Capture | Plain MQTT 3.1.1 subscription, live signal plots, latest JSON, counts of incoming/invalid/overflow messages, bounded recording |
| Scenario Builder | Editable documented expected outcome, ordered fault rules, before/after plot, JSON and prepared CSV exports |
| Replay | Test-only namespaced publishing, adjustable replay speed, optional timestamp rebase, cancellation, acknowledged progress |
| Scenario Library | SQLite storage, open, duplicate, delete (with confirmation), import portable versioned scenario JSON |
| Results | Replay history, export exact input snapshot, copy replay ID, human assessment and matching Runboard runs |

## Screenshots

These screenshots are renders of the actual Telemetry Lab v0.1.0 interface, using its synthetic turbine fixture and a local loopback MQTT test broker. They illustrate a real capture and acknowledged replay, not an AI-generated UI mockup or a real equipment diagnosis.

### Capture — record a live telemetry stream

![Capture view recording JSON readings from a local MQTT broker with a live vibration plot](docs/screenshots/capture.png)

The test broker sent 181 JSON telemetry messages at an accelerated rate. The Capture view recorded all 181, with no invalid messages or queue drops. Select a source topic and numeric signal to inspect before converting the recording into a scenario.

### Scenario Library — reusable regression cases

![Scenario Library with bearing degradation, normal baseline and missing message test cases](docs/screenshots/scenario-library.png)

Manage repeatable cases in a local SQLite library: open or duplicate earlier scenarios, import versioned JSON, and retain expected outcomes independently from the published telemetry.

### Replay — publish a repeatable fault scenario

![Replay view showing 181 of 181 MQTT messages acknowledged at 100 times replay speed](docs/screenshots/replay.png)

The three-minute bearing-degradation scenario was replayed at 100× speed against the local test broker. Every message was acknowledged, and the generated replay topic is isolated from the original equipment topic.

### Results — evaluate transport and correlate agent runs

![Results view showing completed replay, ground truth, unassessed human outcome, and correlated Runboard trace](docs/screenshots/results.png)

Review the exact input revision, ground-truth expectation, replay history and related Runboard trace. The human assessment remains unset because no maintenance agent was invoked during this demonstration.

## Fault rules

Rules are applied in order, to the individual numeric field and optionally to a specific topic. A duration of zero means through the end of the scenario. A rule applies inside the half-open interval `[start, start+duration)`; freeze, spike and drop maintain separate state per topic.

| Type | Magnitude |
|---|---|
| Gradual drift | Added amount per minute elapsed since start |
| Fixed offset | Added amount for each matching sample |
| Single spike | Added amount for the first matching sample per topic |
| Frozen value | Holds the first numeric value observed in the fault window |
| Added noise | Deterministic seeded additive noise, bounded by ±magnitude |
| Missing messages | Drop every Nth matching message, N = rounded magnitude ≥ 1 |

The original recording is never changed by fault rules. A dropped message retains its missing time slot in the replay schedule. The prepared output preserves the original payload fields except for explicitly transformed numeric fields and optional timestamp rebasing. In particular, it **does not recalculate** simulator-generated alarm arrays or operating state when a sensor changes. This is intentional for testing independent detection; add scenarios for inconsistent signals and treat these as synthetic data.

Only top-level numeric JSON fields are currently selectable. `ts_ms` and `seq` are excluded from the numeric signal selector. Topic and field settings are kept separate so charts do not incorrectly join values belonging to different equipment.

## Time and reproducibility

- Capture timing is the consumer's monotonic receipt time, not a claim to have reconstructed the original sensor clock.
- Replay timing is based on captured relative offsets. Rebase existing `ts_ms` and `ts` to the current replay start while preserving the recorded source-time spacing, or disable rebase to replay original timestamps. The compressed wall clock is separate from event time.
- Stable fault rules and seeds make the prepared dataset repeatable. Replay snapshots are persisted before any network publishing; exact serialized revisions are deduplicated by SHA-256. In Results, **Export exact input JSON** retrieves the actual authored input even if the library scenario was subsequently changed or deleted.
- Ground-truth labels are not included in an MQTT message. They are stored in the scenario file for a separate evaluator, not available to the agent through the stream.
- CSV export is the prepared sequence (relative offsets, original topics, numeric columns and full JSON payload). JSON export contains the baseline, rules and expected outcome.

## Maintenance agent / Runboard integration

Telemetry Lab writes transport-level `run.start` and `run.end` events to `~/.runboard/runs` (or `RUNBOARD_DIR`). A transport result of `REPLAY_COMPLETED` is **not** an AI diagnosis evaluation.

For the future maintenance agent:
- Subscribe to `telemetry-lab/replay/#` in a **test** environment. Route the topic's replay ID into the investigation context; the portion after it is the original topic.
- Keep scenario history separate by replay ID so identical asset IDs in concurrent tests do not contaminate each other.
- On an agent Runboard trace, set `run.start.attrs.replay_id` to the ID parsed from the MQTT topic. Results discovers matching traces and displays their own reported outcome; copy the trace path to inspect it in Runboard.
- Parse and validate telemetry, use event-time windows for accelerated replay, and deduplicate message deliveries.
- An external test harness should grade the agent using the exported scenario's expected outcome, and emit `eval.case` events for Eval Workbench. Telemetry Lab does not fabricate a diagnosis or treat delivery success as an agent pass.

See [docs/INTEGRATION.md](docs/INTEGRATION.md) for a suggested architecture, scenario file format and sample correlation event.

## Local storage and limits

Default database: `~/.telemetry-lab/lab.sqlite3`. Set `TELEMETRY_LAB_DB` to use another location. Scenarios, immutable replay inputs, history and human assessments are persisted in SQLite. If opening the database fails, the app displays an in-memory-only warning. The UI lists the most recent 500 replay records. A nonterminal replay left after a process crash is shown as interrupted/unknown.

Limits: 50,000 messages, 64 KiB per payload, 64 MiB of source payloads, 24 hours per scenario, 32 ordered fault rules and a bounded capture queue. The live chart retains the latest 800 readings. For large plots, bucket min/max downsampling preserves brief extrema. Limits and queue drops are visible; a QoS 0 capture cannot prove that every source message was received. Runboard correlation searches the latest 1,000 JSONL files.

Use only a trusted local or lab broker. The first version is intentionally plain MQTT without TLS, credentials or production control access. Do not connect to public or operational equipment brokers. Any consumer used for replay must remain in test mode with no real-world actuation.

## Build a macOS app / sign and notarize

Same structure and workflow as the other Rust desktop apps in `~/dev`:

```sh
bash scripts/bundle-macos.sh
bash scripts/bundle-macos.sh --install
bash scripts/bundle-macos.sh --release
```

The first command builds `target/release/bundle/Telemetry Lab.app` and ad-hoc signs it locally. The second also copies it into Applications. The third invokes your existing `~/dev/app_signing/sign-app.sh` to sign using your Developer ID, build the DMG, notarize and staple it. It supports the same `SIGN_APP`, `SIGN_IDENTITY` and `NOTARY_PROFILE` environment variables. Publishing/signing credentials are not part of this repository.

The app's generated icon is stored in `assets/icon.png` (1024px master), `assets/icon-256.png` (embedded in the executable), and `assets/icon.icns` (bundle icon). No external assets are needed at runtime.

## Layout

| Path | Responsibility |
|---|---|
| `src/main.rs` | Native window, app icon, startup |
| `src/app.rs` | egui views and local interaction state |
| `src/model.rs` | Scenario schema, fault rules, deterministic transforms, demo fixture |
| `src/mqtt.rs` | Background capture and QoS 1 isolated replay worker |
| `src/store.rs` | SQLite scenario/revision history, JSON/CSV import and export |
| `src/runboard.rs` | Append-only replay trace and correlation |
| `tests/core.rs` | Transform, validation, persistence and export tests |
| `tests/mqtt_wire.rs` | Loopback MQTT test with a small test broker |
| `scripts/bundle-macos.sh` | macOS bundle, installation and signing workflow |
| `assets/` | Original native application icon |

## Validation

`cargo test` covers all five UI views without a display, deterministic fault transformations, scope and ordering, topic isolation, timestamp rebasing, invalid input, SQLite revision persistence and independent JSON/CSV exports. A local socket test implements a minimal MQTT 3.1.1 broker and verifies subscription, received JSON, two acknowledged replay publishes, and isolation of the destination topic.

Tests do not validate a real maintenance diagnosis. The maintenance agent is a separate future integration. The first production-like test should use a local Mosquitto instance and a dedicated test agent. Developer ID signing/notarization is intentionally left to your configured release workflow.

## Shared desktop theme

The app uses the Industrial palette and widget style from the shared crate.

The source build uses the local `industrial-egui-theme` crate. Place its source
folder as a sibling of this project (for example, `~/dev/industrial-egui-theme`)
before running Cargo or the macOS bundle script. The compiled app includes
the theme; end users of built binaries do not need the crate. The shared crate
has not yet been published to a registry.
