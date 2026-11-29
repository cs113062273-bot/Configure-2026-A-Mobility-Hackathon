# 04 · Architecture

> Original design, accompanied by implementation and measured results in [07](07-implementation-and-results.md). Historical design details are not blanket implementation claims; code and 07 describe actual algorithms and verification.

`{t}` = our team prefix from the Kafka ACL (e.g. `prahari`). Every topic and consumer group starts with it.

## 1. Deployed system

```mermaid
flowchart LR
  User[Dispatcher in the console]
  Map[OpenFreeMap tiles]
  Optional[Optional MQTT broker or native output]

  subgraph Workspace[Condense Workspace]
    subgraph App[prahari custom application, one replica]
      Sim[Seeded simulator, 244 vehicles]
      In[HTTP scenario, feedback, fuel card and dispatch]
      Route[Normalize, geofence and route]
      Detect[Fuel, trip, driver, battery, health and load detectors]
      Fuse[Fusion, vetoes, baseline, narration and delivery]
      GW[Gateway: WebSocket, evidence and Kafka replay]
      UI[React console]
    end
  end

  subgraph Sandbox[Official Kafka Sandbox, 10 topics]
    Raw[prahari_raw, commands]
    Routed[prahari_normalized, routed]
    Evidence[prahari_evidence, fleet]
    Delivery[prahari_http, mqtt]
    Ops[prahari_ops, state]
  end

  User <--> UI
  UI <--> GW
  UI --> Map
  GW --> In
  In --> Raw
  Sim --> Raw
  Raw -->|scenario controls| Sim
  Raw --> Route
  Routed --> Detect
  Routed -->|baseline inputs| Fuse
  Route --> Routed
  Detect --> Evidence
  Evidence --> Fuse
  Fuse --> Delivery
  Fuse --> Ops
  Ops --> GW
  Evidence --> GW
  Delivery -->|HTTP delivery and retained history| GW
  Delivery -.-> Optional
```

The diagram groups related topics and internal roles. In the Canvas topology, three Condense Applications run the source, normalizer and investigation process independently. The handoffs use `prahari_raw` and `prahari_normalized`. The investigation process contains the remaining detector and enrichment stages, and can receive native HTTPS deliveries from `prahari_http`. The same role groups remain available in a bundled fallback. [Canvas bindings](../services/condense/DEPLOY.md#canvas-deployment) · [Ten-topic map](../services/condense/DEPLOY.md#kafka-layout)

## 2. Logical streams

| Topic | Key | Producer → Consumer | Notes |
|---|---|---|---|
| `raw.telemetry` | vehicle_id | fleetsim → normalizer | 1 Hz per vehicle; AIS-140-style + CAN-like fields |
| `raw.bms` | vehicle_id | fleetsim → normalizer | EV packs, 1 Hz, 16 module temps + 16 cell-group voltages |
| `raw.events` | vehicle_id | fleetsim → normalizer | SOS, tamper, main-power cut, DTC, door, crash g |
| `raw.fuelcard` | vehicle_id | HTTP in → Merge | Pump transactions (litres, ₹, pump id) |
| `raw.dispatch` | vehicle_id | HTTP in → trip-state | Planned route polyline, stops, cargo value, permitted GVW |
| `ops.feedback` | incident_id | HTTP in → fusion-engine | confirm / dismiss / ack with reason |
| `ctl.scenario` | scenario_id | HTTP in → fleetsim | Inject a scripted scenario on a vehicle |
| `norm.telemetry` | vehicle_id | normalizer → Geofence | Canonical schema v1, lineage stamped |
| `geo.telemetry` | vehicle_id | Geofence → Split | + zone membership / enter / exit |
| `ice.telemetry`, `ev.telemetry`, `evt.stream` | vehicle_id | Split → detectors | Routing by vehicle class / frame type |
| `sig.refuel` | vehicle_id | fuel-forensics → Merge | Sensor-measured refuel episodes |
| `sig.fuelrecon` | vehicle_id | Merge → fusion | Refuel ⨝ card txn (or partial on timeout) |
| `signals` | vehicle_id | all detectors → fusion | Unified evidence bus (schema `signal.v1`) |
| `alerts.safety` | vehicle_id | Alert → fusion, gateway | SOS, crash, critical temp (bypass, immediate) |
| `baseline.alerts` | vehicle_id | Alert (baseline profile) → pulse, gateway | Conventional single-threshold alerts for comparison |
| `incidents` | incident_id | fusion → narrator | Lifecycle events (`incident.v1`) |
| `incidents.suppressed` | vehicle_id | fusion → gateway | Hypotheses vetoed or below threshold (`suppression.v1`), "false alarms held back" |
| `incidents.narrated` | vehicle_id | narrator → Data Utility | + narrative (en/hi/kn), end-to-end latency |
| `incidents.ui` | vehicle_id | Data Utility → HTTP out | `_internal` removed, `delivered_via` added |
| `fusion.reliability` | "all" | fusion-engine → fusion-engine, gateway | Learned Beta(a, b) per (evidence type, zone); refreshed during runtime, restored from retained state |
| `state.runtime` | stage / chunk bank | runtime → runtime | Chunked JSON graph state + exact input offsets; acknowledged chunks precede manifest |
| `risk.scores` | "all" | driver-risk → trip-state | 0–100 driver risk per vehicle, every 2 s |
| `ctl.acks` | vehicle_id | fleetsim → gateway | Scenario accepted, chosen vehicle, expected duration |
| `sim.clock` | "clock" | fleetsim → fleet-pulse | Simulated event time and speed factor |
| `metrics` | stage | every app → fleet-pulse | `stage_metrics.v1` once per second (rates, p50/p99, lag, errors) |
| `nudges` | vehicle_id | narrator → MQTT out | Driver-facing short messages |
| `state.vehicles` | vehicle_id | trip-state → gateway | 1 Hz compact twin snapshot for the map |
| `pulse` | "fleet" | fleet-pulse → gateway | 1 s KPIs + per-stage latency + funnel counts |
| `dlq` | origin | any → Logger | Invalid / late / poison messages with reason |

The official Kafka deployment uses ten physical Topics with the `prahari_` prefix, two partitions, replication factor one and 30-minute retention. See the [mapping and wire contract](../services/condense/DEPLOY.md#kafka-layout). Keys preserve per-vehicle order in each physical partition.

## 3. Logical roles in the Condense application

| # | Node | Kind | Purpose |
|---|---|---|---|
| 1 | prahari-fleetsim | Simulator stage | Physics-based fleet + scenario injection |
| 2–5 | HTTP input ×4 | Bundled webhook routes | fuel-card webhook, dispatch, feedback, scenario control |
| 6 | normalizer | Custom transform | Decode, validate, dedup, event-time, lineage, DLQ |
| 7 | Geofence | Bundled enrichment | Depots, legit pumps, dhaba/hotspot zones, customer sites, ghat sections, city zones |
| 8 | Split | **Utility** | Route ICE / EV / events |
| 9 | trip-state | Custom transform | Trip & stop state machine, route adherence, GPS sanity, vehicle twin |
| 10 | fuel-forensics | Custom transform | Kalman + CUSUM fuel drop / refuel, efficiency |
| 11 | driver-risk | Custom transform | Harsh events, overspeed by zone, fatigue clock, risk score |
| 12 | battery-guardian | Custom transform | EV cohort-relative thermal & voltage anomaly |
| 13 | health-prognostics | Custom transform | Overheat forecast, DTC decode, battery sag |
| 14 | load-watch | Custom transform | Overload at departure, load drop at unscheduled stop |
| 15 | Merge | **Utility** | Refuel ⨝ fuel-card, grace 15 min, timeout → emit partial |
| 16 | Alert | **Utility** | Hard-safety rules + baseline rule profile |
| 17 | fusion-engine | Custom transform | Dempster–Shafer fusion, lifecycle, feedback learning, impact ₹ |
| 18 | narrator | Custom transform | Multilingual incident narrative + driver nudges |
| 19 | Data Utility | **Utility** | Shape `incidents.ui` for the HTTP output |
| 20 | fleet-pulse | Custom transform | KPIs, funnel counts, latency percentiles |
| 21 | Logger | **Utility** | DLQ observability |
| 22 | HTTP output | Bundled delivery stage | incidents.ui → gateway |
| 23 | MQTT output | Bundled delivery stage | nudges → driver view |

The table describes logical roles. The official layout runs the roles in one `prahari` Condense Application. The dedicated `prahari_http` and `prahari_mqtt` topics also support native output connectors. The Console shows the role graph and stage metrics.

## 4. Application runtime

The root Dockerfile builds the Console and packages the Python 3.11 application. Every Kafka role subscribes once per physical topic and filters on the logical stream marker. It acknowledges physical offsets after output delivery. Checkpoints store stage state and offsets together. Dedicated local TCP and in-process development retain their per-stream addresses.

Kafka uses idempotent producer writes, `acks=all`, lz4 and murmur2 key partitioning. Recovery has at-least-once semantics. Incident revisions and feedback identifiers support deduplication. Run one replica so stateful cross-topic joins recover from a consistent checkpoint.

See [Condense Workspace deployment](../services/condense/DEPLOY.md) for the runtime inputs, Sandbox limits and recovery behavior. `/healthz` reports readiness and `/api/pulse` exposes stage metrics.

## 5. Stage specifications

### 5.1 prahari-fleetsim (custom input connector)
- **Fleet:** 160 diesel HCVs (Tata Signa / Ashok Leyland class, 35–49 t GVW) on 8 intercity corridors out of Bengaluru (NH-48 Tumakuru, NH-75 Kolar & Kunigal, NH-44 Hosur & Chikkaballapur, NH-275 Mysuru); 80 EV last-mile vehicles (e-3W and e-LCV) on city loops; 10 depots. Route geometry: OSM via OSRM, precomputed (ODbL, attributed).
- **Kinematics:** per-segment target speed by road class with acceleration limits (+0.8 / −1.5 m/s² trucks), traffic noise (Ornstein–Uhlenbeck on speed), stops at dispatch stops, dhabas and pumps.
- **Fuel:** tank 300–400 L; burn = idle 2.5 L/h + distance term (28–38 L/100 km scaled by load factor and speed²); fuel-level sensor = true level + slosh noise ∝ |a| + road roughness (ghat zones ×3) + quantization 0.5 L.
- **EV pack:** 16 modules, lumped thermal RC per module (I²R heating, coolant/ambient exchange), cell-group voltages from SOC-OCV curve − I·R; Bengaluru ambient diurnal 19–31 °C.
- **Device frames:** AIS-140-style (IMEI, packet seq, IGN, main power, emergency button, tamper, GNSS fix, HDOP) + CAN-like J1939 fields (RPM SPN 190, coolant SPN 110, fuel level SPN 96, axle load, odometer).
- **Scenario injector** (consumes `ctl.scenario`, also a scripted timeline for the demo):

| Scenario | What the simulator does | Expected PRAHARI result | Baseline (single-threshold) |
|---|---|---|---|
| `siphon-dhaba` | Unscheduled 15 min stop in hotspot zone, IGN off, 38 L drain | FUEL_THEFT, Bel ≈ 0.95, ₹3.4k | Fires (>20 L) |
| `micro-siphon` | 3 stops × 12 L over 5 h | MICRO_SIPHON, Bel ≈ 0.88 | **Misses** (each < 20 L) |
| `slosh-ghat` | Ghat section, heavy slosh, no real loss | Suppressed (`fuel.slosh_likely`) | **False alarm** |
| `legit-refuel` | Refuel 220 L at HP pump, card txn 220 L | Logged, no incident | — |
| `short-fill` | Card says 200 L, sensor sees 168 L | SHORT_FILL, ₹2.9k | Misses |
| `cargo-tamper` | 3.2 km route deviation, stop 22 min, axle load −1.4 t, door event | CARGO_TAMPER, cargo ₹ at risk | Geofence-exit alert only |
| `fatigue` | 5h10m continuous, 02:00–05:00, rising harsh-event density | DRIVER_FATIGUE + nudge in driver's language | Overspeed alerts only |
| `crash` | 6.1 g, speed → 0, no movement, SOS | CRASH, immediate (<1 s), nearest hospital | Fires |
| `thermal-precursor` | Module 7 heating +1.8 °C/min while parked, ΔV spread rising | EV_THERMAL_PRECURSOR, critical | Fires late (only at 60 °C) |
| `overheat-forecast` | Coolant rising 0.6 °C/min uphill | BREAKDOWN_RISK, ETA to 105 °C, nearest service | Fires only at threshold |
| `overload` | Departure at 52 t on a 49 t permit | OVERLOAD, MV Act fine estimate | Misses |
| `gps-tamper` | Main power cut + GNSS jump in hotspot | Raises theft priors for that vehicle | Tamper alert only |

Deterministic: `SIM_SEED`, `SIM_SPEED` (time compression for long scenarios, 1× default). Fuel-card transactions are POSTed by the simulator to the HTTP input webhook so the HTTP connector path is real.

### 5.2 normalizer
Decode → canonical `telemetry.v1` / `bms.v1` / `event.v1`. Validate ranges (lat/lon, speed 0–150, fuel 0–tank). Dedup on `(vehicle_id, seq)` with an LRU of 10k per partition. Event-time watermark = max(event_ts) − 30 s; later messages → `dlq` with `reason=late`. Stamp `_ln=[["norm", ts_ms]]`. Invalid → `dlq` with field-level reason.

### 5.3 trip-state
Per-vehicle FSM: `PARKED → IDLING → MOVING → STOPPED`. Stop classification against Geofence zones and dispatch stops: `scheduled | depot | legit_pump | hotspot | unscheduled`. Route adherence: cross-track distance to planned polyline (equirectangular projection, segment index cached); `trip.route_deviation` when > 1.5 km for > 3 min. GPS sanity: implied speed > 180 km/h → `gps.jump`. Emits signals `trip.unscheduled_stop{dwell_s, zone}`, `trip.ignition_off_dwell`, `trip.route_deviation{km}`, `gps.jump`, and the 1 Hz `state.vehicles` snapshot.

### 5.4 fuel-forensics
- 1-D Kalman filter per vehicle: state = fuel litres; predict with burn model (speed, RPM, load); measurement noise R = R₀ (1 + k·|a| + 3·ghat).
- Two-sided CUSUM on innovations → drop / refuel onset; episode closed after 60 s of settled signal; size = filtered(after) − filtered(before) − expected burn.
- Signals: `fuel.drop_unexplained{litres, at_stop, z}`, `fuel.slosh_likely{score}`, `fuel.efficiency_anomaly{km_per_l, expected}`; refuel episodes → `sig.refuel`.
- **Micro-siphon accumulator:** rolling 8 h sum of unexplained drops ≥ 6 L each → `fuel.cumulative_loss{litres, n}`.

### 5.5 Merge (utility): fuel reconciliation
Source A `sig.refuel` (key vehicle_id), source B `raw.fuelcard` (key vehicle_id), grace 15 min, timeout → **emit partial**, collision → suffix. Downstream `fusion-engine` reads `sig.fuelrecon`: matched within ±3% → `fuel.card_match` (veto for theft); `card_litres − sensor_litres > 5%` → `fuel.short_fill`; card txn without refuel → `fuel.phantom_txn`.

### 5.6 driver-risk
Harsh brake < −0.40 g, harsh accel > 0.35 g, harsh corner |a_lat| > 0.40 g; overspeed vs zone limit (HCV: NH 80, city 50, ghat 40, school zone 25); continuous driving clock (reset by ≥ 30 min stop); night window 00:00–05:00. Score = EWMA over events per 10 km, 0–100. Signals: `driver.harsh{type,g}`, `driver.overspeed{over_kmh, zone}`, `driver.fatigue_clock{h}`, `driver.risk{score}`.

### 5.7 battery-guardian
Features per pack, 60 s window: max module dT/dt (least squares), ΔT spread, ΔV spread (mV), rest self-discharge. Cohort key = (state ∈ {charging, driving, parked}, ambient bucket 3 °C). Streaming median/MAD per cohort-feature (P² quantiles). Robust z = (x − med)/(1.4826·MAD). Evidence when z > 4 **and** absolute floor (dT/dt > 0.5 °C/min, ΔV > 40 mV). Signals: `ev.thermal_rate{module, c_per_min, z}`, `ev.voltage_spread{mv, z}`, `ev.temp_abs{c}`.

### 5.8 health-prognostics
Coolant implementation: 10-minute/3-minute least-squares slopes plus three adjacent one-minute slopes. Adjacent slopes must remain positive without rapid deceleration, preventing a normal load-step warm-up from masquerading as sustained overheating. Forecasts target 105 °C with an ETA under 25 min and fuse with J1939 DTC evidence. Cranking-voltage sag remains a design extension, not a validated detector in this release.

### 5.9 load-watch
Sum of axle loads vs permitted GVW from dispatch → `load.overload{t_over}` at departure. Load decrease > 500 kg while stopped outside a dispatch drop geofence → `load.drop_unscheduled{kg}`.

### 5.10 Alert (utility): two rule profiles
- **Hard safety** (group by vehicle_id, duration 0) on `evt.stream`: `kind = crash AND detail.g > 4`, `kind = sos` → `alerts.safety` (near-certain evidence for the CRASH playbook).
- **Baseline** (what a typical system does), on `geo.telemetry` and `evt.stream`, cooldown 15 min: `fuel_delta_5m < −20`, `speed_kmh > 80`, `coolant_c > 105`, `module_temp_max > 60`, crash `g > 4`, `main_power_cut` → `baseline.alerts`. Used for the side-by-side comparison and the offline evaluation (`services/prahari/bench.py`).

### 5.11 fusion-engine: the core

**Playbooks** (YAML, versioned): each = hypothesis H, evidence types with base mass, window, spatial scope, vetoes, impact model, action.

| Playbook | Evidence (base mass on H) | Vetoes | Window |
|---|---|---|---|
| FUEL_THEFT | fuel.drop_unexplained (0.75), fuel.drop_candidate (0.35), trip.unscheduled_stop (0.30), zone.hotspot (0.35), trip.ignition_off_dwell (0.25), device.tamper (0.40), gps.jump (0.30) | fuel.card_match (0.90), fuel.slosh_likely (0.80) | stop or moving episode |
| MICRO_SIPHON | fuel.cumulative_loss (0.80), fuel.drop_unexplained (0.25), trip.unscheduled_stop (0.20), zone.hotspot (0.25) | fuel.card_match (0.50) | rolling 8 h |
| SHORT_FILL | fuel.short_fill (0.85), fuel.phantom_txn (0.85), fuel.refuel (0.15) | fuel.sensor_fault (0.80) | refuel episode |
| CARGO_TAMPER | load.drop_unscheduled (0.65), trip.route_deviation (0.35), event.door (0.30), trip.unscheduled_stop (0.20), zone.hotspot (0.15) | zone.customer (0.90) | stop episode, 45 min look-back |
| DRIVER_FATIGUE | driver.fatigue_clock (0.55), driver.harsh_density (0.40), driver.speed_variance (0.30), driver.night (0.25), driver.overspeed (0.15) | driver.rest (0.90) | rolling 2 h |
| CRASH | safety.crash (0.95), safety.sos (0.90), trip.no_motion (0.40) | — | rolling 10 min |
| EV_THERMAL_PRECURSOR | ev.thermal_rate (0.75; differential module rate, cohort z > 4), ev.voltage_spread (0.40), ev.temp_abs > 50 °C (0.40) | — | rolling 20 min |
| BREAKDOWN_RISK | health.overheat_forecast (0.60; sustained ramp only), health.dtc (0.50) | — | rolling 30 min |
| OVERLOAD | load.overload (0.90) | — | trip |

Masses are scaled at run time by the signal's strength (0–1) and the learned reliability α. Source of truth: `services/prahari/playbooks.py`.

**Combination:** frame Θ = {H, ¬H}. Each evidence i → mass mᵢ(H) = αᵢ·baseᵢ, mᵢ(Θ) = 1 − mᵢ(H); vetoes contribute mass on ¬H. Dempster's rule, normalized by conflict K. Outputs **Bel(H)**, **Pl(H)**, **K**. Reliability αᵢ = E[Beta(aᵢ,z, bᵢ,z)] per (evidence type, zone), prior Beta(8,2).

**Evidence scope:** one vote per evidence type (its strongest instance), so a detector that re-emits as a condition worsens cannot count twice. Episode playbooks take evidence carrying the episode id plus episode-less evidence inside a look-back window; rolling playbooks take everything of their types in the window.

**Lifecycle:** open when Bel ≥ 0.60; escalate at ≥ 0.85 for life-safety or critical playbooks; UPDATED on new evidence or a belief change ≥ 0.02; RESOLVED when a veto collapses belief below 0.25 or a self-clearing playbook (fatigue, EV thermal, breakdown) goes quiet; ACKED/DISMISSED from operator feedback. Hypotheses that peak at Bel ≥ 0.40 without opening, or that a veto overturns, are published to `incidents.suppressed`. Dedup key = `(vehicle_id, playbook, scope)`. Every lifecycle change is a new `incident.v1` record with a monotonically increasing `rev`.

**Feedback:** `ops.feedback` confirm → aᵢ += 1 for each contributing evidence in that zone; dismiss → bᵢ += 1. Reliability snapshots are refreshed on `fusion.reliability`, a logical stream on `prahari_state`.

**Impact ₹:** fuel = litres × ₹ 89/L (diesel, Karnataka, state assumption in config); cargo = manifest value × Bel × 0.3 recovery-adjusted; downtime = ₹ 2,500/h × ETA-to-repair; overload = ₹ 20,000 + ₹ 2,000 per extra tonne (MV Amendment Act 2019, s.194(1)); safety playbooks flagged `life_safety=true` and always sorted first.

### 5.12 narrator
Template NLG (deterministic, zero cost) in English, Hindi and Kannada from the incident's evidence list: headline, one-sentence explanation, recommended action; driver nudges ≤ 80 chars. Every figure in a narrative comes from the evidence; no model calls, no paid APIs.

### 5.13 fleet-pulse
1 s tumbling windows: msgs/s per stage (consumes all major topics with its own group), funnel counts (raw → signals → incidents; baseline alerts), active vehicles, ₹ at risk (open incidents), latency p50/p99 per stage from `_ln` stamps (t_stage − t_event). Publishes `pulse.v1`.

## 6. App tier (any stack allowed)

**prahari-gateway** (aiohttp, `services/prahari/gateway/main.py`): receives incidents from the Condense HTTP output (`POST /ingest/incidents`) and measures true end-to-end latency there, consumes `state.vehicles`, `incidents.suppressed`, `pulse`, `nudges`, `ctl.acks` and `fusion.reliability`, and fans out over one WebSocket `/ws` (JSON frames, snapshot on connect, changed vehicles batched every second). REST: `POST /scenario` and `POST /feedback` forward to the Condense HTTP inputs; `GET /replay?vehicle_id=&from=&to=` seeks Kafka by timestamp (`offsets_for_times`) and returns the track; `GET /api/incidents`, `/api/reliability`, `/api/pulse`, `/healthz`. It also serves the built console. Hosted locally with a free Cloudflare quick tunnel or a free Render instance for judge access.

**PRAHARI Console** (React + TypeScript + MapLibre, desktop): talks to the gateway through the `LiveSource` adapter (`frontend/src/data/source.ts`). Until the gateway exists it runs on the scripted `FixtureSource`, which plays pre-written records that follow the data contract and computes no analytics.

## 7. Non-functional targets

| Metric | Target | How measured |
|---|---|---|
| End-to-end latency (event → incident on console) | p50 < 800 ms, p99 < 2 s | `_ln` stamps + gateway receive time |
| Throughput | 250 msgs/s steady (≈ 250 vehicles × 1 Hz), burst 2,000/s | fleet-pulse |
| Signal → incident compression | ≥ 100 : 1 on the scenario mix | fleet-pulse funnel |
| Scenario recall | 12 / 12 scenarios produce the expected outcome | scripted demo run |
| Baseline comparison | PRAHARI catches micro-siphon, short-fill, overload, cargo-tamper that baseline misses; suppresses slosh false alarm | side-by-side panel |
| Restart safety | paired state/offset restore and deduplicated at-least-once replay | real Kafka stage restart, all 11 checkpoints decoded, full-process-tree restart incl. feedback and replay |
