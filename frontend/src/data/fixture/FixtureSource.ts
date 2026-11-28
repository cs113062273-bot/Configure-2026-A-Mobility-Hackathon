// Scripted fixture player used to design the console before the pipeline exists.
// It moves synthetic vehicles along real road geometry and replays hand-written
// incident records on a timeline. It performs no detection or fusion.
import type {
  Feedback, Incident, Playbook, Pulse, ScenarioId, ScenarioRequest, Severity, SourceMessage, StageStat, VehicleState,
} from '../contract'
import { NODES } from '../pipeline'
import type { DataSource, SourceStatus } from '../source'
import { Path, haversine, type GeoFixture, type LonLat, type ZoneGeo } from '../../lib/geo'
import { buildRoster, rng, type RosterVehicle } from './fleet'
import { BUILDERS, buildSuppression, type Ctx } from './templates'

interface Live {
  r: RosterVehicle
  path: Path
  s: number
  dir: 1 | -1
  speed: number
  fuel: number
  soc: number
  risk: number
  pausedUntil: number
  pin?: { p: LonLat; until: number; state: VehicleState['state'] }
  incidents: Set<string>
}

const SCENARIO_PLAYBOOK: Partial<Record<ScenarioId, Playbook>> = {
  'siphon-dhaba': 'FUEL_THEFT',
  'gps-tamper': 'FUEL_THEFT',
  'micro-siphon': 'MICRO_SIPHON',
  'short-fill': 'SHORT_FILL',
  'cargo-tamper': 'CARGO_TAMPER',
  fatigue: 'DRIVER_FATIGUE',
  crash: 'CRASH',
  'thermal-precursor': 'EV_THERMAL_PRECURSOR',
  'overheat-forecast': 'BREAKDOWN_RISK',
  overload: 'OVERLOAD',
}

const ROTATION: Playbook[] = [
  'FUEL_THEFT', 'BREAKDOWN_RISK', 'DRIVER_FATIGUE', 'SHORT_FILL', 'EV_THERMAL_PRECURSOR',
  'CARGO_TAMPER', 'MICRO_SIPHON', 'OVERLOAD', 'FUEL_THEFT', 'CRASH',
]

const STAGE_RATE: Record<string, number> = {
  fleetsim: 1, normalizer: 1, geofence: 1, split: 1, 'trip-state': 0.67, 'fuel-forensics': 0.67, 'driver-risk': 1,
  'battery-guardian': 0.33, 'health-prognostics': 0.67, 'load-watch': 0.67, merge: 0.002, alert: 1, logger: 0.001,
  'fusion-engine': 0.012, 'fleet-pulse': 0.01, narrator: 0.0004, 'data-utility': 0.0004, 'http-out': 0.0004,
  'mqtt-out': 0.0002, 'http-fuelcard': 0.002, 'http-dispatch': 0.001, 'http-feedback': 0.0002, 'http-scenario': 0.0001,
}
const STAGE_P50: Record<string, number> = { 'fusion-engine': 9, 'battery-guardian': 6, 'fuel-forensics': 5, 'trip-state': 4, narrator: 3, merge: 7 }

export class FixtureSource implements DataSource {
  readonly kind = 'fixture' as const
  private live: Live[] = []
  private byId = new Map<string, Live>()
  private incidents = new Map<string, Incident>()
  private timers: number[] = []
  private emit: (m: SourceMessage) => void = () => {}
  private r = rng(7)
  private seq = 0
  private rot = 0
  private funnel = { raw: 912_400, signals: 8_412, incidents: 0, baseline_alerts: 1_288 }
  private zoneRoute = new Map<string, string>()
  private readonly geo: GeoFixture

  constructor(geo: GeoFixture) {
    this.geo = geo
    const paths = new Map(geo.routes.map((rt) => [rt.id, new Path(rt.coords)]))
    for (const v of buildRoster(geo.routes)) {
      const path = paths.get(v.route_id)!
      const l: Live = {
        r: v, path, s: v.s0 * path.length, dir: v.dir, speed: v.cruise_kmh,
        fuel: v.tank_l ? v.tank_l * (0.35 + this.r() * 0.6) : 0, soc: 0.3 + this.r() * 0.65,
        risk: 10 + this.r() * 35, pausedUntil: 0, incidents: new Set(),
      }
      this.live.push(l)
      this.byId.set(v.vehicle_id, l)
    }
    for (const z of geo.zones) {
      let best = ''
      let bd = Infinity
      for (const rt of geo.routes) {
        for (const c of rt.coords) {
          const d = haversine(c, z.center)
          if (d < bd) { bd = d; best = rt.id }
        }
      }
      this.zoneRoute.set(z.id, best)
    }
  }

  start(emit: (m: SourceMessage) => void, status: (s: SourceStatus) => void) {
    this.emit = emit
    status('live')
    this.seedHistory()
    this.tick()
    this.timers.push(window.setInterval(() => this.tick(), 1000))
    const schedule = () => {
      this.timers.push(window.setTimeout(() => {
        this.raise(ROTATION[this.rot++ % ROTATION.length])
        schedule()
      }, 26000 + this.r() * 18000))
    }
    this.timers.push(window.setTimeout(() => this.raise(ROTATION[this.rot++]), 6000))
    schedule()
    this.timers.push(window.setInterval(() => this.suppress(this.r() < 0.5 ? 'slosh' : 'refuel'), 47000))
  }

  stop() {
    this.timers.forEach((t) => { clearInterval(t); clearTimeout(t) })
    this.timers = []
  }

  async injectScenario(req: ScenarioRequest) {
    const now = Date.now()
    if (req.scenario === 'slosh-rough-road' || req.scenario === 'legit-refuel') {
      const kind = req.scenario === 'slosh-rough-road' ? 'slosh' : 'refuel'
      const v = this.pickVehicle('HCV', kind === 'slosh' ? 'nh75-kunigal' : undefined)
      this.emit({ type: 'scenario_ack', data: { scenario: req.scenario, request_id: req.request_id, ok: true, vehicle_id: v.r.vehicle_id, label: v.r.label, ts: now } })
      window.setTimeout(() => this.suppress(kind, v), 1100)
      return
    }
    const pb = SCENARIO_PLAYBOOK[req.scenario]!
    const plan = this.plan(pb, req.scenario === 'gps-tamper')
    this.emit({ type: 'scenario_ack', data: { scenario: req.scenario, request_id: req.request_id, ok: true, vehicle_id: plan.v.r.vehicle_id, label: plan.v.r.label, ts: now } })
    window.setTimeout(() => this.raise(pb, plan), 1100)
  }

  async sendFeedback(fb: Feedback) {
    const inc = this.incidents.get(fb.incident_id)
    if (!inc) return
    const next: Incident = {
      ...inc,
      rev: inc.rev + 1,
      status: fb.verdict === 'dismiss' ? 'DISMISSED' : 'ACKED',
      feedback: fb,
      updated_at: Date.now(),
    }
    this.store(next)
    if (fb.verdict === 'dismiss') this.byId.get(inc.vehicle_id)?.incidents.delete(inc.id)
  }

  // ---------------------------------------------------------------------------

  private store(inc: Incident) {
    this.incidents.set(inc.id, inc)
    this.emit({ type: 'incident', data: inc })
  }

  private placeLabel(l: Live) {
    const rt = this.geo.routes.find((x) => x.id === l.r.route_id)!
    if (rt.kind === 'city') return rt.name.split(' → ')[l.dir === 1 ? 0 : 1] + ' area'
    const km = Math.round(l.s / 1000)
    return `${rt.road} · km ${km} from ${rt.name.split(' → ')[0]}`
  }

  private pickVehicle(cls: 'HCV' | 'EV', route?: string, exclude?: Set<string>): Live {
    const pool = this.live.filter(
      (l) => (cls === 'EV' ? l.r.cls !== 'HCV' : l.r.cls === 'HCV') && (!route || l.r.route_id === route) && l.incidents.size === 0 && !exclude?.has(l.r.vehicle_id),
    )
    const from = pool.length ? pool : this.live.filter((l) => (cls === 'EV' ? l.r.cls !== 'HCV' : l.r.cls === 'HCV'))
    return from[Math.floor(this.r() * from.length)]
  }

  private zones(kind: ZoneGeo['kind']) {
    return this.geo.zones.filter((z) => z.kind === kind)
  }

  private plan(pb: Playbook, tamper = false): { v: Live; p: LonLat; place: string; state: VehicleState['state']; holdMs: number } {
    const pickZone = (kind: ZoneGeo['kind']) => {
      const zs = this.zones(kind)
      return zs[Math.floor(this.r() * zs.length)]
    }
    const jitter = (p: LonLat, m: number): LonLat => [p[0] + (this.r() - 0.5) * m, p[1] + (this.r() - 0.5) * m]
    switch (pb) {
      case 'FUEL_THEFT': {
        const z = pickZone('hotspot')
        const v = this.pickVehicle('HCV', this.zoneRoute.get(z.id))
        return { v, p: jitter(z.center, 0.004), place: z.name + (tamper ? ' (tracker tampered)' : ''), state: 'PARKED', holdMs: 150000 }
      }
      case 'SHORT_FILL': {
        const z = pickZone('pump')
        const v = this.pickVehicle('HCV', this.zoneRoute.get(z.id))
        return { v, p: jitter(z.center, 0.001), place: z.name, state: 'STOPPED', holdMs: 120000 }
      }
      case 'OVERLOAD': {
        const z = this.zones('depot').filter((d) => !d.id.startsWith('EVHUB'))[Math.floor(this.r() * 4)]
        const v = this.pickVehicle('HCV', this.zoneRoute.get(z.id))
        return { v, p: jitter(z.center, 0.002), place: z.name, state: 'IDLING', holdMs: 120000 }
      }
      case 'EV_THERMAL_PRECURSOR': {
        const v = this.pickVehicle('EV')
        return { v, p: v.path.at(v.s).p, place: this.placeLabel(v), state: 'PARKED', holdMs: 180000 }
      }
      case 'CRASH': {
        const v = this.pickVehicle('HCV', this.r() < 0.5 ? 'nh44-hosur' : 'nh44-krishnagiri')
        return { v, p: v.path.at(v.s).p, place: this.placeLabel(v), state: 'STOPPED', holdMs: 240000 }
      }
      case 'CARGO_TAMPER': {
        const v = this.pickVehicle('HCV')
        const here = v.path.at(v.s).p
        return { v, p: [here[0] + 0.018, here[1] + 0.012], place: this.placeLabel(v), state: 'STOPPED', holdMs: 150000 }
      }
      case 'DRIVER_FATIGUE': {
        const v = this.pickVehicle('HCV', ['nh275-mysuru', 'nh44-krishnagiri', 'nh48-sira'][Math.floor(this.r() * 3)])
        return { v, p: v.path.at(v.s).p, place: this.placeLabel(v), state: 'MOVING', holdMs: 0 }
      }
      default: {
        const v = this.pickVehicle('HCV')
        return { v, p: v.path.at(v.s).p, place: this.placeLabel(v), state: pb === 'MICRO_SIPHON' ? 'STOPPED' : 'MOVING', holdMs: pb === 'MICRO_SIPHON' ? 90000 : 0 }
      }
    }
  }

  private raise(pb: Playbook, planned?: ReturnType<FixtureSource['plan']>, at = Date.now()) {
    const plan = planned ?? this.plan(pb)
    const { v } = plan
    if (plan.holdMs > 0) v.pin = { p: plan.p, until: at + plan.holdMs, state: plan.state }
    const ctx: Ctx = { v: v.r, now: at, lat: plan.p[1], lon: plan.p[0], place: plan.place, r: this.r, seq: ++this.seq }
    const built = BUILDERS[pb](ctx)
    v.incidents.add(built.incident.id)
    if (pb === 'DRIVER_FATIGUE') v.risk = 82
    this.funnel.incidents++
    if (built.incident.baseline.fired) this.funnel.baseline_alerts++
    this.store(built.incident)
    if (built.nudge) this.emit({ type: 'nudge', data: built.nudge })
    if (built.incident.status === 'OPEN' && built.incident.severity === 'high') {
      this.timers.push(window.setTimeout(() => {
        const cur = this.incidents.get(built.incident.id)
        if (!cur || cur.status !== 'OPEN') return
        this.store({ ...cur, rev: cur.rev + 1, status: 'ESCALATED', belief: Math.min(0.99, cur.belief + 0.03), updated_at: Date.now() })
      }, 9000 + this.r() * 6000))
    }
    return built.incident
  }

  private suppress(kind: 'slosh' | 'refuel', v?: Live) {
    const veh = v ?? this.pickVehicle('HCV', kind === 'slosh' ? 'nh75-kunigal' : undefined)
    const ctx: Ctx = { v: veh.r, now: Date.now(), lat: 0, lon: 0, place: '', r: this.r, seq: ++this.seq }
    const s = buildSuppression(kind, ctx)
    if (s.baseline_fired) this.funnel.baseline_alerts++
    this.emit({ type: 'suppressed', data: s })
  }

  /** The console opens in a working state: 45 minutes of prior incidents. */
  private seedHistory() {
    const now = Date.now()
    const past: [Playbook, number, Incident['status']][] = [
      ['FUEL_THEFT', 41, 'ACKED'], ['OVERLOAD', 36, 'RESOLVED'], ['BREAKDOWN_RISK', 29, 'ACKED'],
      ['SHORT_FILL', 22, 'OPEN'], ['MICRO_SIPHON', 17, 'ESCALATED'], ['DRIVER_FATIGUE', 11, 'ESCALATED'],
      ['CARGO_TAMPER', 7, 'OPEN'], ['BREAKDOWN_RISK', 3, 'OPEN'],
    ]
    for (const [pb, minAgo, status] of past) {
      const plan = this.plan(pb)
      const at = now - minAgo * 60000
      if (status === 'RESOLVED' || status === 'ACKED') plan.holdMs = 0
      const inc = this.raise(pb, plan, at)
      if (status !== inc.status) this.store({ ...inc, status, rev: inc.rev + 1 })
      if (status === 'RESOLVED' || status === 'ACKED') plan.v.incidents.delete(inc.id)
    }
    this.funnel.signals += 600
  }

  private tick() {
    const now = Date.now()
    const out: VehicleState[] = []
    for (const l of this.live) {
      let p: LonLat
      let heading: number
      let routeProgress: number | undefined
      let state: VehicleState['state'] = 'MOVING'
      let speed = 0
      if (l.pin && l.pin.until > now) {
        p = l.pin.p
        heading = l.path.at(l.s).heading
        state = l.pin.state
        speed = state === 'MOVING' ? l.speed : 0
      } else {
        if (l.pin) l.pin = undefined
        if (now < l.pausedUntil) {
          state = l.r.cls === 'HCV' ? 'IDLING' : 'STOPPED'
        } else {
          l.speed = Math.max(8, Math.min(l.r.cruise_kmh * 1.25, l.speed + (this.r() - 0.5) * 6 + (l.r.cruise_kmh - l.speed) * 0.08))
          speed = l.speed
          l.s += (l.dir * speed) / 3.6
          if (l.s >= l.path.length || l.s <= 0) {
            l.dir = l.dir === 1 ? -1 : 1
            l.s = Math.max(0, Math.min(l.path.length, l.s))
            l.pausedUntil = now + 20000 + this.r() * 40000
          } else if (this.r() < 0.0015) {
            l.pausedUntil = now + 15000 + this.r() * 45000
          }
          if (l.r.tank_l) l.fuel = Math.max(20, l.fuel - speed * 0.0001)
          else l.soc = Math.max(0.08, l.soc - speed * 0.0000035)
        }
        const at = l.path.at(l.s)
        p = at.p
        routeProgress = l.s
        heading = l.dir === 1 ? at.heading : (at.heading + 180) % 360
      }
      l.risk = Math.max(4, Math.min(96, l.risk + (this.r() - 0.5) * 1.2))
      // Twin detail, scripted: a hot module for any vehicle holding a thermal incident.
      const hot = [...l.incidents].some((id) => id.startsWith('inc_ev_t'))
      const seed = l.r.vehicle_id.charCodeAt(5) + l.r.vehicle_id.charCodeAt(8)
      const ambient = 27 + Math.sin(now / 600000) * 2
      const module_temp_c = l.r.tank_l ? undefined : Array.from({ length: 16 }, (_, k) =>
        Math.round((ambient + 4 + ((seed * (k + 3)) % 7) * 0.35 + speed * 0.04 + (hot && k === 6 ? 19 : hot && (k === 5 || k === 7) ? 6 : 0)) * 10) / 10)
      const cell_group_mv = l.r.tank_l ? undefined : Array.from({ length: 16 }, (_, k) =>
        Math.round(3150 + l.soc * 180 - ((seed * (k + 1)) % 9) - (hot && k === 6 ? 70 : 0)))
      const permit = l.r.permit_gvw_kg ?? 0
      const axle_load_kg = l.r.tank_l ? [0.16, 0.28, 0.28, 0.28].map((f, k) => Math.round(permit * 0.82 * f + ((seed * (k + 2)) % 11) * 40)) : undefined
      out.push({
        schema: 'vehicle_state.v1',
        vehicle_id: l.r.vehicle_id,
        label: l.r.label,
        cls: l.r.cls,
        ts: now,
        lat: p[1],
        lon: p[0],
        heading,
        speed_kmh: Math.round(speed * 10) / 10,
        state,
        fuel_l: l.r.tank_l ? Math.round(l.fuel * 10) / 10 : undefined,
        tank_l: l.r.tank_l,
        soc: l.r.tank_l ? undefined : Math.round(l.soc * 1000) / 1000,
        risk: Math.round(l.risk),
        route_id: l.r.route_id,
        route_progress_m: routeProgress,
        driver: l.r.driver,
        open_incidents: [...l.incidents],
        permit_gvw_kg: l.r.permit_gvw_kg,
        coolant_c: l.r.tank_l ? Math.round((84 + speed * 0.05 + ((seed % 5) * 0.6)) * 10) / 10 : undefined,
        axle_load_kg,
        module_temp_c,
        cell_group_mv,
      })
    }
    this.emit({ type: 'vehicles', data: out })
    this.emit({ type: 'pulse', data: this.pulse(now, out.length) })
  }

  private pulse(now: number, active: number): Pulse {
    const base = active * (1 + 0.1 * Math.sin(now / 9000)) + (this.r() - 0.5) * 12
    this.funnel.raw += Math.round(base * 1.6)
    this.funnel.signals += this.r() < 0.6 ? 1 + Math.round(this.r() * 3) : 0
    if (this.r() < 0.08) this.funnel.baseline_alerts++
    const stages: StageStat[] = NODES.map((n) => {
      const rate = (STAGE_RATE[n.id] ?? 0.5) * base * 1.6
      const p50 = (STAGE_P50[n.id] ?? 2.5) * (1 + (this.r() - 0.5) * 0.3)
      return {
        id: n.id,
        msgs_per_s: Math.max(0, Math.round(rate * 10) / 10),
        p50_ms: Math.round(p50 * 10) / 10,
        p99_ms: Math.round(p50 * (2.6 + this.r() * 0.8) * 10) / 10,
        lag: n.id === 'fusion-engine' ? Math.round(this.r() * 6) : Math.round(this.r() * 2),
        errors: 0,
      }
    })
    const open = [...this.incidents.values()].filter((i) => i.status === 'OPEN' || i.status === 'UPDATED' || i.status === 'ESCALATED')
    const bySev: Record<Severity, number> = { critical: 0, high: 0, medium: 0, low: 0 }
    open.forEach((i) => bySev[i.severity]++)
    return {
      schema: 'pulse.v1',
      ts: now,
      stages,
      funnel: { ...this.funnel },
      active_vehicles: active,
      inr_at_risk: open.reduce((a, i) => a + i.impact_inr, 0),
      open_by_severity: bySev,
      e2e_ms: { p50: Math.round(560 + this.r() * 120), p99: Math.round(1250 + this.r() * 300) },
    }
  }
}
