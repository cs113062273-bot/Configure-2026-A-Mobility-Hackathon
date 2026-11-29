# 07 · Implementation and results

What was built, how well it works, and how it goes onto Condense. Companion to the design in [04](04-architecture.md) and the contract in [05](05-data-contract.md).

## 1. What runs

```
fleetsim ──raw.telemetry/bms/events──▶ normalizer ─▶ Geofence ─▶ Split ─┬▶ trip-state ──────────┐
   │  ▲                                                                  ├▶ fuel-forensics ─────┤
   │  └── ctl.scenario ◀── HTTP in /scenario ◀── console                 ├▶ driver-risk ────────┤
   ├── POST /fuelcard ─▶ HTTP in ─▶ raw.fuelcard ─▶ Merge ◀─ sig.refuel  ├▶ battery-guardian ───┤ signals
   └── POST /dispatch ─▶ HTTP in ─▶ raw.dispatch                         ├▶ health-prognostics ─┤
                                                                         ├▶ load-watch ─────────┤
                                      Alert (safety + baseline) ◀────────┘                      ▼
                                                                          fusion-engine ◀── sig.fuelrecon, alerts.safety,
                                                                               │            baseline.alerts, ops.feedback
                                    narrator ◀── incidents ◀───────────────────┤
                                       │                                       └▶ incidents.suppressed, fusion.reliability
                       Data Utility ◀──┤ incidents.narrated
                            │          └▶ nudges ─▶ MQTT out ─▶ driver app
                            └▶ incidents.ui ─▶ HTTP out ─▶ gateway ─▶ console (WebSocket)
                 every stage ─▶ metrics ─▶ fleet-pulse ─▶ pulse ─▶ gateway
```

| Part | Code | Notes |
|---|---|---|
| Fleet simulator (custom input connector) | `services/prahari/fleetsim/` | 244 vehicles (160 diesel trucks on 8 NH corridors, 84 EVs on 6 Bengaluru loops), seeded physics: OU pace noise, diesel burn, tank slosh, coolant, axle loads, 16-module EV packs with I²R heating and passive cooling, harsh events, DTCs, refuels with fuel-card transactions. 12 scripted scenarios act on real vehicles. |
| Custom apps (11) | `services/prahari/stages/`, `fleetsim/` | normalizer, trip-state, fuel-forensics, driver-risk, battery-guardian, health-prognostics, load-watch, fusion-engine, narrator, fleet-pulse, fleetsim. One image, `PRAHARI_ROLE` picks the stage; a comma list runs several in one container. |
| Condense built-ins | configured in `services/condense/pipeline.json` | Geofence (33 zones), Split (4 profiles), Alert ×3 (safety, baseline telemetry/events), Merge (refuel ⨝ fuel card, 15 min grace), Data Utility, Logger, HTTP Input ×4, HTTP Output, MQTT Output. `stages/shims.py` stands in for them locally, driven by the same JSON. |
| Runtime | `runtime.py`, `bus/` | Per-stage consumer groups, lineage stamps (`_ln`), DLQ, 1 s metrics, `/healthz`. Three interchangeable buses: Kafka (confluent-kafka), a local TCP broker with Kafka semantics, in-process. |
| Gateway | `gateway/main.py` | Receives incidents from HTTP Output and measures true end-to-end latency there; WebSocket fan-out; scenario and feedback commands forwarded to HTTP Input; replay from Kafka by timestamp. Serves the console. |
| Console | `frontend/` | Live mode on `?source=live`: incidents with evidence, belief and conflict, small-multiple telemetry, en/hi/kn narratives, replayed vehicle track, Pipeline X-ray from real per-stage metrics and lineage, fleet twins, scenario lab with the driver's phone. |
| Evaluation | `bench.py`, `tests/` | The full pipeline in virtual time, scored against injected ground truth and against the baseline on the same telemetry. |

### Detector notes (what makes each one more than a threshold)

- **fuel-forensics**: a Kalman filter tracks true fuel while moving, with measurement noise that grows with longitudinal acceleration and on rough road, so slosh barely moves the estimate. A large raw drop the filter does not confirm becomes `fuel.drop_candidate` plus the `fuel.slosh_likely` veto. Stopped, the median of the last three readings measures drops and refuels. Unexplained drops of 6 L or more accumulate over 8 h, which catches micro-siphoning (3 × 12 L) that never crosses a 20 L alert floor.
- **battery-guardian**: compares each pack with packs in the same state right now (charging / driving / parked × 3 °C ambient bucket) using rolling median/MAD. The feature is the hottest module's heating rate minus the median rate of its own pack, so warm-up after a stop, hills and fast charging cancel out. Only packs that have stayed in one state for the full window are scored, and only healthy settled packs teach the cohort.
- **health-prognostics**: forecasts time to 105 °C from a 3-minute slope, with a 10-minute comparison and three adjacent one-minute slope checks. A load-step warm-up after a flat interval fooled the original two-window guard; the adjacent windows reject that decelerating rise while preserving sustained failure ramps.
- **trip-state**: deterministic stop episodes shared by every detector (same id from the same frames, no coordination), stop classification against plan and zones, route deviation, GNSS jumps (and the spoofed fix is kept out of the twin), sudden stop with no motion.
- **driver-risk**: fatigue clock against the 4.5 h limit, harsh-event density against the driver's own history, pace variance against the driver's own long-run variance, zone-aware overspeed, night driving, a 0–100 risk score.
- **load-watch**: overload on the second moving frame of a trip, axle load falling at an unplanned stop, rear door opened away from planned stops.
- **Merge → fusion**: refuel measured by the sensor joined with the fuel-card transaction. A match within 5% suppresses with the reason; a shortfall of more than 5% and at least 8 L is a short-fill; a card transaction with no refuel is a phantom.

### Fusion engine

`stages/fusion.py` and `playbooks.py`. Per playbook, a hypothesis scoped to a stop episode or a rolling per-vehicle window gathers one vote per evidence type (its strongest instance). Each vote becomes a mass, base × signal strength × learned reliability α. Vetoes put their mass on ¬H. Dempster's rule (`ds.py`) gives belief, plausibility and conflict. The incident opens at Bel ≥ 0.60 and escalates at ≥ 0.85 for life-safety and critical playbooks. It resolves when a veto collapses belief or a self-clearing condition goes quiet. Near misses (Bel ≥ 0.40) and veto-overturned hypotheses are published as suppressions, together with whether the baseline alarmed there.

Operator feedback updates Beta(a, b) per (evidence type, zone). Four dismissals at one hotspot lower that hotspot's weight for that evidence without touching other zones (`tests/test_fusion_learning.py`). The table is snapshotted to a compacted topic and restored on restart.

Every incident carries a rupee figure with its basis (litres × ₹89, cargo value × exposure, MV Act s.194(1) overload fine, downtime and tow, vehicle value for EV thermal), a recommended action using the nearest hospital, service centre or fuel station, and telemetry series for the drawer charts.

## 2. Evaluation

**Method.** `python -m prahari.bench --hours 2.5 --gap 6 --seeds 2026,7,42` runs the fleet model and every stage synchronously in virtual time, from 21:30 IST on 28 Nov 2026. Records pass between stages as JSON exactly as in the live runtime. Each run injects the 12 scenarios six simulated minutes apart on vehicles the scenarios pick themselves; ids, vehicles and start times are the ground truth. Both systems see the same telemetry:

- **PRAHARI**: incidents from the fusion engine, and suppressions for the two benign scenarios.
- **Baseline**: what a conventional telematics rule set raises from the same stream, run as a second Alert-utility profile: fuel drop > 20 L in 5 min, coolant > 105 °C, pack > 60 °C, crash g > 4, tracker power cut, speed > 80 km/h.

An incident counts as a detection only if the expected playbook opens on the injected vehicle **after injection**, within twice the scenario duration plus 30 min. An unrelated playbook on that vehicle is still a false alarm. The original scorer incorrectly claimed all incidents on injected vehicles; its strict rerun exposed one breakdown false alarm on an overloaded vehicle (retained in `evaluation-strict-before.json`). After the adjacent-slope fix, strict scoring returns zero. The tradeoff is explicit: seed 42 overheat detection moves from 1,360 to 1,500 simulated seconds, still 240 seconds before its baseline; the three-seed median remains 1,060 seconds. Genuine simulated fatigue beyond 4.5 h remains a natural true incident; baseline overspeed facts are reported separately.

**Current results** (from [evaluation-strict.json](evaluation-strict.json); original [evaluation.json](evaluation.json) retained):

| Measure (3 runs, 1,830 vehicle-hours, 329,400 telemetry frames) | PRAHARI | Baseline |
|---|---|---|
| Injected incidents detected | **30 / 30** | 15 / 30 |
| Benign look-alikes (slosh, legitimate refuel) | **6 / 6 held back with the reason** | 3 / 6 raised a false alarm |
| False alarms | **0** | 19 (fuel drop, pack and coolant thresholds, plus the slosh alarms) |
| Natural incidents the simulated world produced | 21 fatigue incidents on drivers who really passed 4.5 h without a break | – |
| Out-of-scope alerts | – | 47 overspeed alerts |
| Evidence signals per operator-facing incident | 119 : 1 (6,063 signals) | – |

Per scenario, time from injection to the incident opening (simulated seconds, median of three seeds):

| Scenario | PRAHARI | Detect (s) | Belief | Baseline | Baseline detect (s) |
|---|---|---|---|---|---|
| Siphoning at a dhaba | 3/3 | 320 | 0.83 | 3/3 (fuel_drop) | 380 |
| Tracker tampering + drain | 3/3 | 340 | 0.87 | 3/3 (tamper) | 100 |
| Micro-siphoning (3 × 12 L) | 3/3 | 2380 | 0.62 | 0/3 (silent) | – |
| Pump short-fill | 3/3 | 580 | 0.78 | 0/3 (silent) | – |
| Cargo tampering | 3/3 | 860 | 0.73 | 0/3 (silent) | – |
| Driver fatigue | 3/3 | 1240 | 0.73 | 1/3 (overspeed) | 20 |
| Collision | 3/3 | 20 | 0.99 | 3/3 (crash) | 0 |
| EV thermal precursor | 3/3 | 200 | 0.81 | 3/3 (pack_temp) | 1780 |
| Engine overheat ahead | 3/3 | 1060 | 0.63 | 2/3 (coolant) | 1790 |
| Overloaded departure | 3/3 | 60 | 0.85 | 0/3 (silent) | – |
| Slosh on rough road | held back 3/3 | – | – | false alarm 3/3 | – |
| Legitimate refuel | held back 3/3 | – | – | silent 3/3 | – |

**Reading the numbers honestly.**
- The simulator and the detectors were written by the same team. The scenarios are designed to look like the real thing to the sensors (the pipeline only ever sees telemetry), but this is not field data. The evaluation shows the pipeline is internally consistent and that fusion beats single thresholds on the same stream; it does not prove field accuracy.
- Seeds 2026, 7 and 42 now form the development/regression suite; seed 42 exposed the new load-step false positive and is no longer a holdout. Independent sensor traces below use a different generator.
- The baseline is a fair copy of common telematics rules, not a straw man. It does catch the dhaba siphon, the crash and the tracker cut. Where both systems catch something, PRAHARI's main advantage is the explanation, the price and the suppression of look-alikes rather than speed.

**Historical local TCP run:** approximately 0.2 s p50; this was not Kafka or Condense evidence. **Real Apache Kafka acceptance:** 12/12 scenarios over 212.3 wall seconds, 244 vehicles, median 331 raw events/s, **440 ms p50 / 491 ms p99** for 10 first-open incident deliveries, measured from source lineage to gateway HTTP receipt. WebSocket reception was exercised, but browser paint/network latency is not included. The six-process layout co-locates roles while every stage uses Kafka. Details: `kafka-live.json`.

## 3. Engineering checks that found real bugs

| Check | What it found | Fix |
|---|---|---|
| First benchmark run | Simulated trucks exceeded 80 km/h constantly: the OU pace noise scaled with dt instead of √dt | Euler–Maruyama step; HCV max speeds now median 66, p99 82 km/h |
| First benchmark run | EV packs settled near 60 °C while driving | I²R coefficient corrected; driving packs now median 27 °C, p99 34 °C |
| Thermal precursor missed | Passive cooling capped the module's rise at ~1 °C/min | Accelerating self-heating (Arrhenius-like), which is how internal shorts behave |
| EV false alarms | Warm-up after stops and charger plug-in looked anomalous | Differential (module vs own pack) rate; settled-state guard |
| Breakdown false alarms | Linear extrapolation of normal warm-up | Sustained-ramp test (recent slope ≥ 70% of long slope) |
| Broker round-trip test | The TCP broker relayed values as Python reprs, so subscribers silently stopped | Values re-serialised as JSON; reader tolerates bad lines |
| Kafka review | Record timestamps were simulation time; brokers reject records > 1 h in the future (Kafka ≥ 3.6) | Wall-clock record timestamps, event time in the payload, replay seeks by wall time and filters by event time |

## Local Kafka

Start Apache Kafka 4.3.2 with JDK 21 from `services/`.

```powershell
python -m prahari.kafka_local --kafka-home C:/tools/kafka_2.13-4.3.2 --java C:/tools/jdk-21/bin/java.exe
```

In a second terminal with the same Python environment, create the local topics and start the pipeline.

```powershell
$env:PRAHARI_BUS = 'kafka'
$env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:9092'
$env:PRAHARI_PREFIX = 'prahari-local'
python -m prahari.topics --create --replication 1 --partitions 2
python -m prahari.launch --bus kafka --compact --prefix prahari-local
```

Use `docker compose up --build` for a containerised local Kafka and console. [Condense deployment](../services/condense/DEPLOY.md#canvas-deployment)

## Fuel investigation

The saved 1.0.3 local browser run covers reopening a fuel investigation, replaying its first stop and recording a confirmation. The 1.0.5 lab uses the newer local Canvas record. [Browser run](fuel-investigation-kafka.json) · [Canvas run](../frontend/src/data/fuel-comparison-canvas.json)

## Transport and recovery

| Evidence | Result | Artifact |
|---|---|---|
| Real Kafka full pipeline, HTTP in/out and WS | 12/12 scenario outcomes; 244 twins; replay returned 21 points | `kafka-live.json` |
| Kafka transport + normalizer | 12/12: 3-partition ordering/keyed replay, future/unordered event time, unprocessed-offset protection, checkpoint restore, dedup, malformed/late DLQ; exactly 2,050 valid outputs | `kafka-integration.json` |
| 2,000-record acknowledged burst | producer 17,500/s; normalizer 11,866/s in the final run (earlier loaded run 6,534/s) | `kafka-integration.json` |
| All custom-app checkpoints | 11/11 restored; fusion history used six chunks (~2.6 MB encoded), without reducing history | `kafka-checkpoints.json` |
| Full process-tree restart | **8/8**, 14.44 s to fresh post-restart data from all 244 vehicles; board, learned reliability and dismissal restored; duplicate feedback ignored; 96 replay points across the pause; a new crash delivered | `kafka-recovery.json` |
| Single-broker forced crash/restart | 4/4: 100 acknowledged records persisted + 100 buffered during outage, exactly 200 records; retry completed in 13.49 s | `kafka-broker-recovery.json` |
| Local MQTT broker + subscriber | 5/5: en/hi/kn received, QoS 1 PUBACK, reconnect, internal-field stripping, outage propagation | `mqtt-integration.json` |
| Independent analytic RAW traces | **51/51**, 17 cases × seeds 113/509/919; every pipeline stage sees raw sensor/card/dispatch data, never labels | `independent-evaluation.json` |
| Regression suite | Full 21-test run passed; 2 new deployment/measurement invariants plus targeted recovery/transport follow-ups passed (23 unique tests) | `services/tests/` |
| Console | TypeScript/build pass; lint has zero warnings; Kafka replay slider/playback added | `frontend/` |

The independent suite imports neither `Fleet`, `Scenario` nor `bench`. It uses analytic trajectories with separate noise, including common-mode EV heating, oscillating fuel sensors, planned unloading, normal warm-up, load-step warm-up and phantom fuel-card invoices. It is still authored by the same team, not third-party/field validation. Its first 42/45 result exposed an inconsistent trace that burned fuel with ignition off; correcting the trace gave 45/45 without detector tuning. Two targeted cases brought the final suite to 51.

Reliability uses versioned, whitelisted JSON graph snapshots (including simulator RNG and shared fusion references), exact input partition offsets, two alternating chunk banks and a manifest acknowledged last. On restart, consumers seek to the checkpoint positions, not prefetched/group positions. Outputs are at least once; IDs/revisions dedup delivery, and repeated operator verdicts do not train twice. Checkpoints do not promise Kafka transactions or arbitrary multi-replica scaling. Recovery requires the checkpoint and necessary retained input history to remain available.

Runtime transport defaults: 10-second consumer session timeout and 30-second producer delivery timeout (configurable). The broker restart took 13.49 seconds, close to the former 15-second delivery budget, so the default was widened without changing steady-state latency. The normalizer rejects null/non-finite numeric sensor fields into DLQ. Local MQTT now waits for QoS 1 PUBACK and raises a delivery failure when retries exhaust; Kafka input is not acknowledged on failure. Install the optional local broker with `pip install -r requirements-integration.txt`, then run `python -m prahari.mqtt_probe` (aMQTT 0.12.2, development only).
