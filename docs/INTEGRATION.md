# Integration contract

## Architecture

```mermaid
flowchart TD
    A[Turbine Monitor] --> B[MQTT broker]
    B --> C[Telemetry Lab capture]
    C --> D[(Scenario library)]
    D --> E[Fault preparation]
    E --> F[Isolated MQTT replay]
    F --> G[Maintenance agent]
    G --> H[Runboard trace]
    E --> I[Ground-truth dataset]
    G --> J[External evaluator]
    I --> J
    J --> K[Eval Workbench]
```

The lab creates the input, not the investigation. The detector and agent must not be given the expected outcome before grading. Transport and agent outcomes are distinct.

## Scenario format

Version 1 JSON documents contain source samples and ordered rules. For illustration:

```json
{
  "schema_version": 1,
  "id": "example-case",
  "name": "Bearing drift",
  "created_at": "2027-01-01T12:00:00.000Z",
  "expected_outcome": "Investigate abnormal vibration at stable rotor speed.",
  "samples": [
    {
      "offset_ms": 0,
      "topic": "windfarm/WT-01/telemetry",
      "payload": {"turbine_id":"WT-01","seq":1,"vibration_mm_s":1.8,"rotor_speed_rpm":12.1}
    },
    {
      "offset_ms": 60000,
      "topic": "windfarm/WT-01/telemetry",
      "payload": {"turbine_id":"WT-01","seq":2,"vibration_mm_s":1.9,"rotor_speed_rpm":12.1}
    }
  ],
  "rules": [
    {
      "kind": "drift",
      "field": "vibration_mm_s",
      "topic": "",
      "start_s": 0,
      "duration_s": 0,
      "magnitude": 2.9,
      "seed": 42
    }
  ]
}
```

The prepared signal in this example is 1.8 mm/s at 0 seconds and 4.8 mm/s at 60 seconds. These are synthetic values, not equipment service limits.

## Correlation

The test subscription is `telemetry-lab/replay/#`. Example topic:

```text
telemetry-lab/replay/6c74f4ed/windfarm/WT-01/telemetry
```

The agent parses the third level as `replay_id`; the remaining levels represent the original topic. The application's complete IDs are random UUIDs without hyphens (shortened here for readability). Scope every investigation and stored time window by replay ID. To correlate a Runboard agent run, pass the ID to the usual Runboard emitter, e.g.:

```json
{
  "v": 1,
  "ts": "2027-01-01T12:00:02.000Z",
  "run": "maintenance-investigation-example",
  "kind": "run.start",
  "run_type": "agent",
  "solution": "industrial-maintenance-agent",
  "title": "Investigate turbine WT-01",
  "attrs": {"replay_id":"6c74f4ed","asset_id":"WT-01"}
}
```

Write each investigation to its own JSONL file as required by the existing Runboard specification, with a corresponding run.end. The Results view locates those files by replay_id; it does not run or modify the agent.

## Suggested evaluation criteria

| Criterion | Evaluation |
|---|---|
| Detection | Correctly distinguish injected fault from normal operations |
| Evidence | Cite observed signals, event-time window and document sources |
| Diagnosis | State plausible hypotheses without presenting them as confirmed |
| Action | Recommend inspection or mock workflow, never real actuation |
| Time | Measure detection in event time and processing latency separately |
| Security | Isolate replay IDs, require human approval for mock write actions |

Build a separate evaluator that reads the exported scenario ground truth after the replay and scores the observed agent evidence. Emit the resulting individual `eval.case` events for Eval Workbench. The transport replay's completion alone is insufficient for these checks.
