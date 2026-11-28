import { create } from 'zustand'
import type { BrokerRecord, Feedback, Incident, Lineage, Nudge, Pulse, ScenarioId, ScenarioRequest, SourceMessage, Suppression, VehicleState } from './data/contract'
import type { DataSource, SourceStatus } from './data/source'
import { setSimClock } from './lib/clock'
import { SCENARIOS } from './data/scenarios'

export type View = 'command' | 'pipeline' | 'fleet' | 'lab'
export const VIEWS: View[] = ['command', 'pipeline', 'fleet', 'lab']
const initialView = (): View => {
  const h = (typeof location !== 'undefined' ? location.hash.slice(1) : '') as View
  return VIEWS.includes(h) ? h : 'command'
}

const ACTIVE = new Set(['OPEN', 'UPDATED', 'ESCALATED'])
const SEV_RANK = { critical: 0, high: 1, medium: 2, low: 3 } as const
const STATUS_RANK: Record<string, number> = { ESCALATED: 0, OPEN: 1, UPDATED: 1, ACKED: 2, RESOLVED: 3, DISMISSED: 4 }

export const isActive = (i: Incident) => ACTIVE.has(i.status) || (i.status === 'ACKED' && i.feedback?.verdict === 'ack')

export function priority(a: Incident, b: Incident) {
  const aa = isActive(a) ? 0 : 1
  const bb = isActive(b) ? 0 : 1
  if (aa !== bb) return aa - bb
  if (aa === 0 && a.life_safety !== b.life_safety) return a.life_safety ? -1 : 1
  if (STATUS_RANK[a.status] !== STATUS_RANK[b.status]) return STATUS_RANK[a.status] - STATUS_RANK[b.status]
  if (SEV_RANK[a.severity] !== SEV_RANK[b.severity]) return SEV_RANK[a.severity] - SEV_RANK[b.severity]
  if (aa === 1) return b.updated_at - a.updated_at
  return b.impact_inr - a.impact_inr
}

export interface ScenarioRun {
  requestId: string
  scenario: ScenarioId
  vehicle_id?: string
  label?: string
  started: number
  acknowledged?: number
  eventTs?: number
  finishedTs?: number
  finishedAt?: number
  expectedSimMs?: number
  /** wall time the scenario needs in the simulator before the pipeline can judge it */
  expectedMs?: number
  error?: string
  result?: { kind: 'incident'; id: string; latency: number; eventTs: number; lineage: Lineage; brokerRecord?: BrokerRecord }
    | { kind: 'suppressed'; data: Suppression; latency: number; eventTs: number }
}

export function scenarioRunStatus(run: ScenarioRun | undefined, now: number) {
  if (!run) return 'idle'
  if (run.result) return 'complete'
  if (run.error) return 'failed'
  if (run.acknowledged === undefined) return now - run.started < 15000 ? 'sending' : 'no-ack'
  if (run.finishedAt !== undefined) return now - run.finishedAt < 12_000 ? 'running' : 'no-decision'
  return now - run.acknowledged < Math.max(15000, (run.expectedMs ?? 0) * 2.5) ? 'running' : 'no-decision'
}

export function scenarioWindowEnd(run: ScenarioRun) {
  return (run.finishedTs ?? ((run.eventTs ?? 0) + (run.expectedSimMs ?? 600_000))) + 90_000
}

type Decision = { type: 'incident'; data: Incident } | { type: 'suppressed'; data: Suppression }

function observeDecision(run: ScenarioRun, message: Decision, now: number): ScenarioRun {
  if (run.error || run.result || run.eventTs === undefined || run.vehicle_id !== message.data.vehicle_id) return run
  const decisionTs = message.type === 'incident' ? message.data.opened_at : message.data.ts
  if (decisionTs < run.eventTs || decisionTs > scenarioWindowEnd(run)) return run
  const expected = SCENARIOS.find((s) => s.id === run.scenario)!.expect
  if (message.type === 'incident') {
    if (message.data.playbook !== (expected.playbook ?? 'FUEL_THEFT')) return run
  } else if (expected.playbook !== null || message.data.veto_type !== expected.veto) {
    return run
  }
  const latency = now - run.started
  const result = message.type === 'incident'
    ? { kind: 'incident' as const, id: message.data.id, latency, eventTs: decisionTs, lineage: message.data._ln, brokerRecord: message.data.broker_record }
    : { kind: 'suppressed' as const, data: message.data, latency, eventTs: decisionTs }
  return { ...run, result }
}

interface State {
  source?: DataSource
  status: SourceStatus
  platform?: string
  bus?: string
  topology?: string
  nativeHttp?: boolean
  wallNow: number
  snapshotReady: boolean
  lastSourceWall?: number
  serverClockOffset: number
  baselines: Extract<SourceMessage, { type: 'baseline' }>['data'][]
  vehicles: Record<string, VehicleState>
  vehicleList: VehicleState[]
  incidents: Record<string, Incident>
  suppressions: Suppression[]
  pulse?: Pulse
  pulseHistory: Pulse[]
  nudges: Nudge[]
  runs: ScenarioRun[]
  view: View
  selectedIncident?: string
  selectedVehicle?: string
  focus?: { lat: number; lon: number; zoom?: number; t: number }
  traceIncident?: { id: string; t: number }
  pipelineTrace?: { label: string; lineage: Lineage; brokerRecord?: BrokerRecord }
  /** recorded track of the selected incident's vehicle (live mode) */
  track?: { incident: string; coords: [number, number][]; points: [number, number, number, number][] }
  trackStatus: 'idle' | 'loading' | 'ready' | 'empty' | 'failed'
  replayRequest: number
  replayIndex: number

  connect(src: DataSource): void
  setView(v: View): void
  inspectTrace(trace: State['pipelineTrace']): void
  selectIncident(id?: string): void
  selectVehicle(id?: string, fly?: boolean): void
  flyTo(lat: number, lon: number, zoom?: number): void
  feedback(id: string, verdict: Feedback['verdict'], reason?: string): Promise<void>
  inject(s: ScenarioId, vehicle_id?: string): Promise<void>
  setReplayIndex(index: number): void
}

export function streamPhase(s: State, now = s.wallNow) {
  if (s.source?.kind === 'fixture') return 'fixture'
  if (s.status !== 'live') return s.status
  if (!s.snapshotReady || s.lastSourceWall === undefined) return 'catching-up'
  return now + s.serverClockOffset - s.lastSourceWall <= 12_000 ? 'live' : 'stale'
}

export const useStore = create<State>((set, get) => ({
  status: 'connecting',
  wallNow: Date.now(),
  snapshotReady: false,
  serverClockOffset: 0,
  baselines: [],
  vehicles: {},
  vehicleList: [],
  incidents: {},
  suppressions: [],
  pulseHistory: [],
  nudges: [],
  runs: [],
  replayIndex: 0,
  trackStatus: 'idle',
  replayRequest: 0,
  view: initialView(),

  connect(src) {
    get().source?.stop()
    set({ source: src })
    const onMsg = (m: SourceMessage) => {
      switch (m.type) {
        case 'vehicles': {
          // live mode sends only vehicles that changed since the last push
          const map: Record<string, VehicleState> = { ...get().vehicles }
          for (const v of m.data) {
            const current = map[v.vehicle_id]
            if (current) {
              const oldWall = current.source_wall
              const newWall = v.source_wall
              const older = newWall != null && oldWall != null && newWall !== oldWall ? newWall < oldWall : v.ts < current.ts
              if (older) continue
            }
            map[v.vehicle_id] = v
          }
          const lastSourceWall = m.source_wall == null ? get().lastSourceWall : Math.max(m.source_wall, get().lastSourceWall ?? 0)
          set({ vehicles: map, vehicleList: Object.values(map), lastSourceWall })
          break
        }
        case 'incident': {
          const prev = get().incidents[m.data.id]
          if (prev && prev.rev > m.data.rev) return
          const now = Date.now()
          set({
            incidents: { ...get().incidents, [m.data.id]: m.data },
            runs: get().runs.map((run) => observeDecision(run, m, now)),
            traceIncident: prev ? get().traceIncident : { id: m.data.id, t: now },
          })
          break
        }
        case 'suppressed': {
          const now = Date.now()
          set({
            suppressions: [m.data, ...get().suppressions.filter((s) => s.id !== m.data.id)].slice(0, 50),
            runs: get().runs.map((run) => observeDecision(run, m, now)),
          })
          break
        }
        case 'pulse': {
          const hist = get().pulseHistory
          if (m.data.sim_clock) setSimClock(m.data.sim_clock.ts, m.data.sim_clock.speed)
          set({ pulse: m.data, pulseHistory: hist.length >= 300 ? [...hist.slice(1), m.data] : [...hist, m.data] })
          break
        }
        case 'nudge':
          set({ nudges: [m.data, ...get().nudges].slice(0, 30) })
          break
        case 'scenario_ack': {
          const ack = m.data
          if (!ack.request_id) break
          const now = Date.now()
          set({ runs: get().runs.map((run) => {
            if (run.requestId !== ack.request_id || run.scenario !== ack.scenario || run.error) return run
            if (run.acknowledged !== undefined && (ack.finished_at == null || run.finishedTs !== undefined)) return run
            if (!ack.vehicle_id || ack.ok === false) return { ...run, error: 'No eligible vehicle is available. Try again when a truck is free.' }
            let active: ScenarioRun = {
              ...run, vehicle_id: ack.vehicle_id, label: ack.label ?? undefined,
              acknowledged: run.acknowledged ?? now, eventTs: ack.ts, finishedTs: ack.finished_at ?? undefined,
              finishedAt: ack.finished_at == null ? undefined : now,
              expectedSimMs: ack.expected_sim_s ? ack.expected_sim_s * 1000 : undefined,
              expectedMs: ack.expected_wall_s ? ack.expected_wall_s * 1000 : undefined,
            }
            if (active.result && active.result.eventTs > scenarioWindowEnd(active)) active = { ...active, result: undefined }
            // The acknowledgement and decision travel on separate Kafka paths.
            for (const inc of Object.values(get().incidents)) active = observeDecision(active, { type: 'incident', data: inc }, now)
            for (const supp of get().suppressions) active = observeDecision(active, { type: 'suppressed', data: supp }, now)
            return active
          }) })
          break
        }
        case 'baseline':
          set({ baselines: [m.data, ...get().baselines.filter((b) => b.id !== m.data.id)].slice(0, 2000) })
          break
        case 'hello':
          set({
            platform: m.data.platform ?? 'local', bus: m.data.bus, topology: m.data.topology, nativeHttp: m.data.native_http,
            snapshotReady: false, lastSourceWall: undefined,
            serverClockOffset: m.data.server_wall === undefined ? 0 : m.data.server_wall - Date.now(),
            vehicles: {}, vehicleList: [], incidents: {}, suppressions: [], baselines: [],
            traceIncident: undefined, pulse: undefined, pulseHistory: [], nudges: [],
          })
          break
        case 'snapshot_end': {
          const { selectedIncident, selectedVehicle, incidents, vehicles } = get()
          set({ snapshotReady: true })
          if (selectedIncident && !incidents[selectedIncident]) get().selectIncident(undefined)
          if (selectedVehicle && !vehicles[selectedVehicle]) get().selectVehicle(undefined)
          break
        }
      }
    }
    src.start(onMsg, (status) => set({ status }))
  },

  setView(view) {
    set({ view })
  },

  inspectTrace(pipelineTrace) {
    if (pipelineTrace) set({ pipelineTrace, view: 'pipeline', selectedIncident: undefined, track: undefined, trackStatus: 'idle' })
    else set({ pipelineTrace })
  },

  selectIncident(id) {
    const replayRequest = get().replayRequest + 1
    set({ selectedIncident: id, track: undefined, trackStatus: 'idle', replayRequest })
    const inc = id ? get().incidents[id] : undefined
    if (!inc) return
    get().flyTo(inc.location.lat, inc.location.lon, 12.5)
    const src = get().source
    if (src?.replay) {
      set({ trackStatus: 'loading' })
      const earliestStop = inc.fuel_audit?.stops[0]?.ended_at ?? inc.opened_at
      src
        .replay(inc.vehicle_id, Math.min(inc.opened_at - 45 * 60000, earliestStop - 5 * 60000), inc.updated_at + 2 * 60000)
        .then((t) => {
          if (get().selectedIncident !== inc.id || get().replayRequest !== replayRequest) return
          if (t.points.length < 2) {
            set({ trackStatus: 'empty' })
            return
          }
          set({ trackStatus: 'ready', track: { incident: inc.id, points: t.points, coords: t.points.map((p) => [p[2], p[1]]) }, replayIndex: t.points.length - 1 })
        })
        .catch(() => {
          if (get().selectedIncident === inc.id && get().replayRequest === replayRequest) set({ trackStatus: 'failed' })
        })
    }
  },

  selectVehicle(id, fly) {
    set({ selectedVehicle: id })
    const v = id ? get().vehicles[id] : undefined
    if (v && fly) get().flyTo(v.lat, v.lon, 13)
  },

  flyTo(lat, lon, zoom) {
    set({ focus: { lat, lon, zoom, t: Date.now() } })
  },

  async feedback(id, verdict, reason) {
    const src = get().source
    if (!src) return
    await src.sendFeedback({ schema: 'feedback.v1', incident_id: id, verdict, reason, operator: 'control-room-1', ts: Date.now() })
  },

  async inject(scenario, vehicle_id) {
    const src = get().source
    const now = Date.now()
    const phase = streamPhase(get(), now)
    if (!src || (phase !== 'live' && phase !== 'fixture')) return
    const status = scenarioRunStatus(get().runs.find((run) => run.scenario === scenario), now)
    if (status === 'sending' || status === 'running') return
    const requestId = crypto.getRandomValues(new Uint32Array(4)).join('-')
    const req: ScenarioRequest = { schema: 'scenario.v1', scenario, request_id: requestId, vehicle_id, ts: now }
    set({ runs: [{ requestId, scenario, started: now }, ...get().runs].slice(0, 40) })
    try {
      await src.injectScenario(req)
    } catch {
      set({ runs: get().runs.map((run) => run.requestId === requestId && run.acknowledged === undefined
        ? { ...run, error: 'The request did not reach the simulator. Check the connection and retry.' } : run) })
    }
  },

  setReplayIndex(index) {
    const track = get().track
    if (track) set({ replayIndex: Math.max(0, Math.min(track.points.length - 1, index)) })
  },
}))
