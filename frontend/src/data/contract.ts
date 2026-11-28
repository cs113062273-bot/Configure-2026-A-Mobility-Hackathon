// TypeScript mirror of docs/05-data-contract.md (v1).
// The console renders only these shapes, whichever source produces them.

export type Lang = 'en' | 'hi' | 'kn'
export type VehicleClass = 'HCV' | 'EV3W' | 'ELCV'
export type MotionState = 'MOVING' | 'STOPPED' | 'IDLING' | 'PARKED' | 'CHARGING'
export type Severity = 'critical' | 'high' | 'medium' | 'low'
export type IncidentStatus = 'OPEN' | 'UPDATED' | 'ESCALATED' | 'RESOLVED' | 'ACKED' | 'DISMISSED'
export type Playbook =
  | 'FUEL_THEFT'
  | 'MICRO_SIPHON'
  | 'SHORT_FILL'
  | 'CARGO_TAMPER'
  | 'DRIVER_FATIGUE'
  | 'CRASH'
  | 'EV_THERMAL_PRECURSOR'
  | 'BREAKDOWN_RISK'
  | 'OVERLOAD'

export type Lineage = [stage: string, ts: number][]
export type BrokerRecord = { topic: string; partition: number; offset: number }

export interface VehicleState {
  schema: 'vehicle_state.v1'
  vehicle_id: string
  label: string
  cls: VehicleClass
  ts: number
  lat: number
  lon: number
  heading: number
  speed_kmh: number
  state: MotionState
  fuel_l?: number
  tank_l?: number
  soc?: number
  risk: number
  route_id: string
  route_progress_m?: number
  source_wall?: number
  driver: { name: string; lang: Lang }
  open_incidents: string[]
  // Optional twin detail (present for the selected vehicle in live mode).
  coolant_c?: number
  axle_load_kg?: number[]
  permit_gvw_kg?: number
  module_temp_c?: number[]
  cell_group_mv?: number[]
}

export interface Evidence {
  type: string
  label: string
  mass: number
  alpha: number
  ts: number
  source: string
}

export interface Veto {
  type: string
  label: string
  applied: boolean
}

export interface Incident {
  schema: 'incident.v1'
  broker_record?: BrokerRecord
  id: string
  rev: number
  vehicle_id: string
  vehicle_label: string
  playbook: Playbook
  title: string
  status: IncidentStatus
  severity: Severity
  life_safety: boolean
  resolution?: string
  delivered_via?: string
  belief: number
  plausibility: number
  conflict: number
  opened_at: number
  updated_at: number
  location: { lat: number; lon: number; place: string }
  impact_inr: number
  impact_basis: string
  evidence: Evidence[]
  vetoes: Veto[]
  action: { code: string; label: string }
  narrative: Record<Lang, string>
  series: { t: number[]; [channel: string]: number[] }
  baseline: { fired: boolean; rule: string; fired_at?: number; lead_s?: number }
  /** First live delivery to the gateway, when measured. */
  latency_ms: number | null
  feedback?: Pick<Feedback, 'verdict' | 'operator' | 'reason' | 'ts'>
  fuel_audit?: {
    total_l: number
    stops: { ended_at: number; loss_l: number; episode_id: string }[]
  }
  _ln: Lineage
}

export interface StageStat {
  id: string
  msgs_per_s: number
  p50_ms: number | null
  p99_ms: number | null
  lag: number | null
  errors: number | null
  source?: string
}

export interface Pulse {
  schema: 'pulse.v1'
  ts: number
  stages: StageStat[]
  funnel: { raw: number; signals: number; incidents: number; baseline_alerts: number }
  active_vehicles: number
  inr_at_risk: number
  open_by_severity: Record<Severity, number>
  e2e_ms: { p50: number | null; p99: number | null; n?: number }
  /** live mode: the simulated fleet clock (event time) and its speed relative to wall time */
  sim_clock?: { ts: number; wall: number; speed: number } | null
  /** live mode: head-to-head with the Alert-utility baseline, computed in the pipeline */
  vs_baseline?: {
    prahari_incidents: number
    baseline_also_fired: number
    baseline_missed: number
    baseline_alerts: number
    baseline_noise: number
    false_alarms_suppressed: number
    suppressed: number
    median_lead_s: number | null
  }
}

export interface Nudge {
  schema: 'nudge.v1'
  vehicle_id: string
  lang: Lang
  text: string
  level: 'info' | 'warn' | 'critical'
  ts: number
  via?: string
}

export interface Feedback {
  schema: 'feedback.v1'
  incident_id: string
  verdict: 'confirm' | 'dismiss' | 'ack'
  reason?: string
  operator: string
  ts: number
}

export interface ScenarioRequest {
  schema: 'scenario.v1'
  scenario: ScenarioId
  request_id?: string
  vehicle_id?: string
  ts: number
}

export type ScenarioId =
  | 'siphon-dhaba'
  | 'micro-siphon'
  | 'slosh-rough-road'
  | 'legit-refuel'
  | 'short-fill'
  | 'cargo-tamper'
  | 'fatigue'
  | 'crash'
  | 'thermal-precursor'
  | 'overheat-forecast'
  | 'overload'
  | 'gps-tamper'

/** A hypothesis the fusion engine evaluated and deliberately did not raise. */
export interface Suppression {
  schema: 'suppression.v1'
  broker_record?: BrokerRecord
  id: string
  vehicle_id: string
  vehicle_label: string
  playbook: Playbook
  reason: string
  belief: number
  veto_type?: string | null
  fuel_slosh?: { raw_drop_l: number; filtered_drop_l: number; rough_road: boolean }
  baseline_fired: boolean
  evidence?: Pick<Evidence, 'type' | 'label' | 'mass'>[]
  _ln?: Lineage
  ts: number
}

// Messages a source pushes to the console.
export type SourceMessage =
  | { type: 'vehicles'; data: VehicleState[]; source_wall?: number | null }
  | { type: 'incident'; data: Incident }
  | { type: 'suppressed'; data: Suppression }
  | { type: 'pulse'; data: Pulse }
  | { type: 'nudge'; data: Nudge }
  | { type: 'scenario_ack'; data: { scenario: ScenarioId; request_id?: string | null; ok?: boolean; vehicle_id: string | null; ts: number; label?: string | null; expected_sim_s?: number | null; expected_wall_s?: number | null; finished_at?: number | null } }
  | { type: 'baseline'; data: { id: string; vehicle_id: string; ts: number; rule: string; observed?: { fuel_delta_5m?: number } } }
  | { type: 'hello'; data: { mode: string; prefix?: string; bus?: string; platform?: string; server_wall?: number; topology?: string; native_http?: boolean } }
  | { type: 'snapshot_end' }
