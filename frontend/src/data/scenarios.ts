import type { Playbook, ScenarioId, VehicleClass } from './contract'

export interface ScenarioMeta {
  id: ScenarioId
  name: string
  story: string
  needs: VehicleClass | 'ANY_EV'
  /** Expected PRAHARI outcome. null playbook = the right answer is to raise nothing. */
  expect: { playbook: Playbook | null; text: string; veto?: string }
  baseline: { outcome: 'fires' | 'misses' | 'false-alarm' | 'late' | 'silent'; text: string }
}

export const SCENARIOS: ScenarioMeta[] = [
  {
    id: 'siphon-dhaba',
    name: 'Siphoning at a dhaba',
    story: 'Unscheduled 12-minute stop in a known hotspot, engine off, 38 L drained.',
    needs: 'HCV',
    expect: { playbook: 'FUEL_THEFT', text: 'Fuel theft · high confidence' },
    baseline: { outcome: 'fires', text: 'Fires: drop over 20 L' },
  },
  {
    id: 'micro-siphon',
    name: 'Micro-siphoning',
    story: 'Three drains of about 12 L at separate stops. Each stays below the 20 L alert threshold.',
    needs: 'HCV',
    expect: { playbook: 'MICRO_SIPHON', text: 'Cumulative loss across stops' },
    baseline: { outcome: 'misses', text: 'Misses: every drop under 20 L' },
  },
  {
    id: 'slosh-rough-road',
    name: 'Slosh on rough road',
    story: 'Road works near Kunigal shake the tank sensor. No fuel is actually lost.',
    needs: 'HCV',
    expect: { playbook: null, text: 'Suppressed: slosh veto', veto: 'fuel.slosh_likely' },
    baseline: { outcome: 'false-alarm', text: 'False alarm' },
  },
  {
    id: 'legit-refuel',
    name: 'Legitimate refuel',
    story: 'A full refuel at an approved pump, matched by the fuel-card transaction.',
    needs: 'HCV',
    expect: { playbook: null, text: 'Reconciled, no incident', veto: 'fuel.card_match' },
    baseline: { outcome: 'silent', text: 'Silent' },
  },
  {
    id: 'short-fill',
    name: 'Pump short-fill',
    story: 'Fuel card billed 200 L. The tank sensor measured 168 L going in.',
    needs: 'HCV',
    expect: { playbook: 'SHORT_FILL', text: 'Short-fill · dispute while at pump' },
    baseline: { outcome: 'misses', text: 'Misses: no card data' },
  },
  {
    id: 'cargo-tamper',
    name: 'Cargo tampering',
    story: '3.2 km off route, 22-minute stop, axle load down 1.4 t, rear door opened.',
    needs: 'HCV',
    expect: { playbook: 'CARGO_TAMPER', text: 'Cargo at risk · priced from manifest' },
    baseline: { outcome: 'misses', text: 'Misses: no load or door rule' },
  },
  {
    id: 'fatigue',
    name: 'Driver fatigue',
    story: 'Past 5 hours without a 30-minute break; pace drifting, harsh braking climbing.',
    needs: 'HCV',
    expect: { playbook: 'DRIVER_FATIGUE', text: 'Fatigue + nudge in driver’s language' },
    baseline: { outcome: 'misses', text: 'At most an overspeed alert' },
  },
  {
    id: 'crash',
    name: 'Collision',
    story: '6.1 g impact, speed to zero, no movement, SOS pressed.',
    needs: 'HCV',
    expect: { playbook: 'CRASH', text: 'Crash · immediate, nearest hospital' },
    baseline: { outcome: 'fires', text: 'Fires' },
  },
  {
    id: 'thermal-precursor',
    name: 'EV thermal precursor',
    story: 'One module self-heats while parked, faster and faster; cell-voltage spread widens.',
    needs: 'ANY_EV',
    expect: { playbook: 'EV_THERMAL_PRECURSOR', text: 'Critical · minutes before 60 °C' },
    baseline: { outcome: 'late', text: 'Fires only at 60 °C' },
  },
  {
    id: 'overheat-forecast',
    name: 'Engine overheat ahead',
    story: 'Fan clutch fails (DTC 977): coolant ramps about 0.6 °C/min toward 105 °C.',
    needs: 'HCV',
    expect: { playbook: 'BREAKDOWN_RISK', text: 'Forecast ETA to 105 °C' },
    baseline: { outcome: 'late', text: 'Fires only at 105 °C' },
  },
  {
    id: 'overload',
    name: 'Overloaded departure',
    story: 'Loaded 3 t over its permitted gross weight, then leaves the depot.',
    needs: 'HCV',
    expect: { playbook: 'OVERLOAD', text: 'Overload · MV Act fine estimate' },
    baseline: { outcome: 'misses', text: 'Misses' },
  },
  {
    id: 'gps-tamper',
    name: 'Tracker tampering',
    story: 'Main power cut and a GNSS jump inside a hotspot, followed by a fuel drop.',
    needs: 'HCV',
    expect: { playbook: 'FUEL_THEFT', text: 'Tamper raises theft belief' },
    baseline: { outcome: 'late', text: 'Tamper and fuel-drop alerts, unlinked' },
  },
]

export const FUEL_COMPARISON = SCENARIOS.filter((scenario) => scenario.id === 'micro-siphon' || scenario.id === 'slosh-rough-road')

export const PLAYBOOK_META: Record<Playbook, { label: string; short: string }> = {
  FUEL_THEFT: { label: 'Fuel theft', short: 'Fuel' },
  MICRO_SIPHON: { label: 'Micro-siphoning', short: 'Fuel' },
  SHORT_FILL: { label: 'Pump short-fill', short: 'Fuel' },
  CARGO_TAMPER: { label: 'Cargo tampering', short: 'Cargo' },
  DRIVER_FATIGUE: { label: 'Driver fatigue', short: 'Driver' },
  CRASH: { label: 'Collision', short: 'Safety' },
  EV_THERMAL_PRECURSOR: { label: 'EV thermal precursor', short: 'Battery' },
  BREAKDOWN_RISK: { label: 'Breakdown risk', short: 'Health' },
  OVERLOAD: { label: 'Overload', short: 'Load' },
}
