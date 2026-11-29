# 05 · Data Contract (v1)

Interface shared by the simulator, stages, gateway and console. TypeScript mirror: `frontend/src/data/contract.ts`. Python validation: `services/prahari/stages/normalizer.py`.

Conventions: JSON, UTF-8, `snake_case`. Times are epoch **milliseconds** (`ts`) in event time. Every record has `schema` (`name.vN`) so consumers can evolve. Keys = `vehicle_id` unless noted. Every derived record carries `_ln`, a lineage list of `[stage, ts_ms]`.

Shared physical Kafka topics add a top-level `_prahari_stream` for transport routing. The runtime removes it before a stage receives the record. Dedicated delivery topics keep the original payload. See the [physical topic map](../services/condense/DEPLOY.md#kafka-layout).

## Raw layer

### telemetry.v1 (`raw.telemetry` → `norm.telemetry`)
```json
{
  "schema": "telemetry.v1", "vehicle_id": "KA01AB4821", "imei": "861234050012345", "seq": 48213,
  "ts": 1795902000000, "lat": 13.0921, "lon": 77.4012, "heading": 312, "speed_kmh": 61.4,
  "gnss_fix": true, "hdop": 0.9, "ign": true, "main_power": true, "sos": false, "tamper": false,
  "rpm": 1480, "coolant_c": 86.5, "fuel_l": 214.5, "odometer_km": 182340.2,
  "axle_load_kg": [6800, 10200, 10100, 9900], "accel_g": {"lon": -0.05, "lat": 0.02, "vert": 0.98},
  "_ln": [["sim", 1795902000000], ["norm", 1795902000041]]
}
```
After Geofence: `"zones": ["NH48_CORRIDOR", "HOTSPOT_DOBBASPET"]`, `"zone_event": {"enter": "HOTSPOT_DOBBASPET"}`.

### bms.v1 (`raw.bms`)
```json
{ "schema": "bms.v1", "vehicle_id": "KA51EV0312", "ts": 1795902000000, "soc": 0.62, "pack_v": 51.2, "pack_a": -42.0,
  "charging": false, "ambient_c": 27.5, "module_temp_c": [31.2, 31.0, "... 16 values"], "cell_group_mv": [3201, 3199, "... 16 values"] }
```

### event.v1 (`raw.events`)
`kind ∈ sos | tamper | main_power_cut | door_open | door_close | dtc | crash`, plus `detail` (e.g. `{"spn": 110, "fmi": 0}` or `{"g": 6.1}`).

### fuelcard.v1 (`raw.fuelcard`, via HTTP input)
`{ "schema": "fuelcard.v1", "txn_id", "vehicle_id", "ts", "pump_id", "pump_name", "litres", "amount_inr" }`

### dispatch.v1 (`raw.dispatch`, via HTTP input)
`{ "schema": "dispatch.v1", "trip_id", "vehicle_id", "route_id", "polyline": [[lon,lat],…], "stops": [{"name","lat","lon","radius_m","kind":"pickup|drop|rest"}], "cargo": {"desc","value_inr"}, "permit_gvw_kg", "driver": {"id","name","lang":"hi|kn|en"} }`

## Evidence layer

### signal.v1 (`signals`)
```json
{ "schema": "signal.v1", "id": "sig_KA01AB4821_fuel_48213", "vehicle_id": "KA01AB4821", "ts": 1795902000000,
  "type": "fuel.drop_unexplained", "value": 38.2, "unit": "L", "strength": 0.91,
  "episode_id": "stop_KA01AB4821_1795901100000", "zone": "HOTSPOT_DOBBASPET",
  "attrs": {"at_stop": true, "z": 7.4}, "source": "fuel-forensics", "_ln": [...] }
```
`strength` ∈ [0,1] is the detector's own confidence; fusion multiplies it with the playbook base mass and the learned reliability α.

Signal types: `trip.unscheduled_stop`, `trip.ignition_off_dwell`, `trip.route_deviation`, `gps.jump`, `fuel.drop_unexplained`, `fuel.cumulative_loss`, `fuel.slosh_likely`, `fuel.efficiency_anomaly`, `fuel.card_match`, `fuel.short_fill`, `fuel.phantom_txn`, `driver.harsh`, `driver.overspeed`, `driver.fatigue_clock`, `driver.night`, `driver.risk`, `ev.thermal_rate`, `ev.voltage_spread`, `ev.temp_abs`, `health.overheat_forecast`, `health.dtc`, `health.battery_sag`, `load.overload`, `load.drop_unscheduled`, `safety.crash`, `safety.sos`, `device.tamper`.

## Incident layer (what the console renders)

### incident.v1 (`incidents.ui`)
```json
{
  "schema": "incident.v1", "id": "inc_7f3a", "rev": 3, "vehicle_id": "KA01AB4821", "vehicle_label": "KA-01-AB-4821",
  "playbook": "FUEL_THEFT", "title": "Fuel siphoning at unscheduled stop",
  "status": "ESCALATED", "severity": "high", "life_safety": false,
  "belief": 0.94, "plausibility": 0.98, "conflict": 0.03,
  "opened_at": 1795901900000, "updated_at": 1795902000000,
  "location": {"lat": 13.2101, "lon": 77.2544, "place": "Dhaba cluster, NH-48 near Dobbaspet"},
  "impact_inr": 3400, "impact_basis": "38.2 L × ₹89/L",
  "evidence": [
    {"type": "fuel.drop_unexplained", "label": "Fuel fell 38.2 L with engine off", "mass": 0.52, "alpha": 0.83, "ts": 1795901960000, "source": "fuel-forensics"},
    {"type": "trip.unscheduled_stop", "label": "Unscheduled stop, 15 min", "mass": 0.21, "alpha": 0.86, "ts": 1795901100000, "source": "trip-state"}
  ],
  "vetoes": [{"type": "fuel.card_match", "label": "No fuel-card transaction in ±15 min", "applied": false}],
  "action": {"code": "CALL_DRIVER", "label": "Call driver, hold at next checkpoint, request CCTV from the dhaba"},
  "narrative": {"en": "…", "hi": "…", "kn": "…"},
  "series": {"t": [...], "fuel_l": [...], "speed_kmh": [...], "ign": [...]},
  "baseline": {"fired": true, "rule": "fuel_drop > 20 L / 300 s"},
  "latency_ms": 612,
  "_ln": [["sim", …], ["norm", …], ["geofence", …], ["fuel-forensics", …], ["fusion", …], ["narrator", …]]
}
```
`status ∈ OPEN | UPDATED | ESCALATED | RESOLVED | ACKED | DISMISSED`; `severity ∈ critical | high | medium | low`.

Micro-siphoning incidents can include `fuel_audit: {total_l, stops: [{episode_id, ended_at, loss_l}]}`. Each row is an observed stop used in the cumulative calculation. `ended_at` is event time and can be used to seek the retained vehicle track. The total is calculated before the individual stop readings are rounded.

## App layer

### vehicle_state.v1 (`state.vehicles`, 1 Hz)
`{ "schema": "vehicle_state.v1", "vehicle_id", "label", "cls": "HCV|EV3W|ELCV", "ts", "lat", "lon", "heading", "speed_kmh", "state": "MOVING|STOPPED|IDLING|PARKED|CHARGING", "fuel_l"?, "tank_l"?, "soc"?, "risk": 0-100, "route_id", "driver": {"name","lang"}, "open_incidents": ["inc_…"] }`

Simulated positions on the assigned route may carry `route_progress_m`, the distance along `route_id` from the first waypoint. Detours and injected GPS jumps omit it. The browser follows the route between consecutive fresh values. After a gap, or when the route distance is unavailable, it displays the latest position without interpolating across the missing segment. Gateway vehicle views include `source_wall` when the original lineage has a wall timestamp.

### pulse.v1 (`pulse`, 1 s)
```json
{ "schema": "pulse.v1", "ts": 1795902000000,
  "stages": [{"id": "normalizer", "msgs_per_s": 251, "p50_ms": 4, "p99_ms": 11, "lag": 0, "errors": 0}, "…"],
  "funnel": {"raw": 912400, "signals": 8412, "incidents": 37, "baseline_alerts": 1288},
  "active_vehicles": 240, "inr_at_risk": 182300, "open_by_severity": {"critical": 1, "high": 4, "medium": 9, "low": 6},
  "e2e_ms": {"p50": 610, "p99": 1420, "n": 34} }
```

### suppression.v1 (`incidents.suppressed`)
A hypothesis that peaked at Bel ≥0.40 but stayed below the open threshold, or was vetoed. This is a decision record, not independent ground truth proving a false alarm was avoided.
`{ "schema": "suppression.v1", "id", "vehicle_id", "vehicle_label", "playbook", "reason": "Fuel-level swing matches slosh on road works (veto 0.8)", "belief": 0.18, "veto_type": "fuel.slosh_likely", "baseline_fired": true, "ts" }`

For a measured slosh veto, `fuel_slosh: {raw_drop_l, filtered_drop_l, rough_road}` carries the source detector's readings alongside the suppression reason.

Refuel records include `observation_complete`. An incomplete refuel or invoice without enough tank telemetry yields `fuel.observation_gap` on the existing suppression stream. A newly raised `SHORT_FILL` incident includes `fuel_observation` with the kind of sensor coverage used. Older short-fill reports without this marker are kept in console history with an explicit review status.

With native HTTPS delivery configured, `incidents.ui` carries a signed `_delivery_proof` for the record ID and revision. The callback must provide that proof. The gateway retrieves the incident and `broker_record` from its Kafka subscription and excludes the proof from browser and API output. The console uses `delivered_via` and the recorded lineage to distinguish native delivery, bundled HTTP delivery, and recovery from retained Kafka records.

The bundled Kafka delivery path exposes `_ln` on both incident and suppression messages. When the delivery handler consumes a Kafka record, the console copy can also include `broker_record: {topic, partition, offset}` for that delivery's physical record. For an incident this is the consumed `incidents.ui` record. For a suppression this is the consumed `incidents.suppressed` record. The coordinates identify a retained Kafka record and have the same retention limit as its topic.

### feedback.v1 (console → gateway → HTTP input → `ops.feedback`)
`{ "schema": "feedback.v1", "incident_id", "verdict": "confirm|dismiss|ack", "reason"?, "operator", "ts" }`

### scenario.v1 (console → gateway → HTTP input → `ctl.scenario`)
`{ "schema": "scenario.v1", "scenario": "micro-siphon", "request_id"?, "vehicle_id"?, "ts" }`

The simulator echoes `request_id` in `scenario_ack.v1` with `ok`, the assigned vehicle, its scenario start event time and expected wall duration. The console matches the acknowledgement to its request. It reads decisions for that vehicle and scenario window without injecting scenario identifiers into detector telemetry.

The simulator emits a second acknowledgement with the original start `ts` and the actual event-time `finished_at`. The console uses that boundary and a short event-time grace interval for decisions delivered across different topics. The gateway includes recent request acknowledgements and observed baseline alerts in the reconnect snapshot. Vehicle messages expose `source_wall`, the newest source lineage timestamp in the batch. The console uses this to distinguish a connected socket from an active fleet stream.

An `ACKED` incident with feedback verdict `ack` remains in the operator's queue. Confirming records verdict `confirm` and closes the review. Dismissing records `dismiss`. This preserves the existing feedback schema and the distinction between taking ownership and reaching a conclusion.

### nudge.v1 (`nudges` → MQTT `prahari/{vehicle_id}/nudge`)
`{ "schema": "nudge.v1", "vehicle_id", "lang", "text", "level": "info|warn|critical", "ts" }`

## Runtime/replay additions

- `checkpoint.v1` in `state.runtime`: `version=2`, `role`, wall `ts`, `positions=[[physical_topic, actual_partition, next_offset], …]`, `chunks`, `bank`, `generation`. Each chunk carries the same generation and ≤500 KB of base64-compressed, whitelisted JSON graph state. All chunks are acknowledged before manifest. No pickle is deserialized from Kafka.
- Kafka record timestamps are wall time; payload `ts` is event time. Replay uses persisted `sim.clock` anchors and actual partitions, tolerates unordered event time and reads to captured high watermarks. Anchors preserve the mapping across pauses/restarts.
- Stage latency, lag and errors may be `null` for native nodes where only output-topic throughput is observed. Unknown counters must not become invented zeros. `PRAHARI_NATIVE_OBSERVER=1` enables these observations in fleet-pulse.
- Gateway `hello` includes `platform=local|condense` and `bus`. Local Kafka must not display itself as an official deployment. The driver preview labels Kafka fan-out separately from MQTT delivery.
- The Gateway reports live first-delivery latency from the first evidence stamp through receipt. Historical restore and lineage from before Gateway startup are excluded. Gateway-delivered incidents keep their first latency across revisions, and `e2e_ms` reports null percentiles until a live sample arrives. `n` counts live first deliveries since startup.
- Evidence `mass` already includes learned α; the UI must not multiply α again. Incident IDs now include full vehicle IDs and event timestamps.
