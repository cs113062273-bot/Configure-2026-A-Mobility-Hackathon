// The logical stage graph shown by Pipeline X-ray.
// Live mode matches pulse.stages[].id against these ids.

export type NodeKind = 'connector-in' | 'connector-out' | 'prebuilt' | 'utility' | 'app'

export interface PipeNode {
  id: string
  label: string
  kind: NodeKind
  col: number
  row: number
  detail: string
}

export const KIND_LABEL: Record<NodeKind, string> = {
  'connector-in': 'Input connector',
  'connector-out': 'Output connector',
  prebuilt: 'Enrichment',
  utility: 'Utility',
  app: 'Custom stage',
}

export const COLUMNS = ['Sources', 'Ingest', 'Enrich · route', 'Detect', 'Fuse', 'Deliver', 'Outputs']

export const NODES: PipeNode[] = [
  { id: 'fleetsim', label: 'prahari-fleetsim', kind: 'connector-in', col: 0, row: 0, detail: '244 vehicles · AIS-140 + CAN frames · scenario injector' },
  { id: 'http-fuelcard', label: 'HTTP in · fuel card', kind: 'connector-in', col: 0, row: 1.6, detail: 'Pump transactions webhook' },
  { id: 'http-dispatch', label: 'HTTP in · dispatch', kind: 'connector-in', col: 0, row: 2.6, detail: 'Trip plans, stops, cargo, GVW permit' },
  { id: 'http-feedback', label: 'HTTP in · feedback', kind: 'connector-in', col: 0, row: 3.6, detail: 'Operator confirm / dismiss' },
  { id: 'http-scenario', label: 'HTTP in · scenario', kind: 'connector-in', col: 0, row: 4.6, detail: 'Scenario control → fleetsim' },

  { id: 'normalizer', label: 'normalizer', kind: 'app', col: 1, row: 0, detail: 'Validate · dedup · event time · lineage · DLQ' },
  { id: 'logger', label: 'Logger · DLQ', kind: 'utility', col: 1, row: 1.6, detail: 'Invalid and late messages' },

  { id: 'geofence', label: 'Geofence', kind: 'prebuilt', col: 2, row: 0, detail: '33 zones: depots, pumps, hotspots, customers, hospitals' },
  { id: 'split', label: 'Split', kind: 'utility', col: 2, row: 1, detail: 'ICE / EV / device events' },
  { id: 'merge', label: 'Merge', kind: 'utility', col: 2, row: 2.6, detail: 'Refuel ⨝ fuel card · 15 min grace' },
  { id: 'alert', label: 'Alert', kind: 'utility', col: 2, row: 3.6, detail: 'Hard safety + baseline profile' },

  { id: 'trip-state', label: 'trip-state', kind: 'app', col: 3, row: 0, detail: 'Stop FSM · route adherence · GPS sanity' },
  { id: 'fuel-forensics', label: 'fuel-forensics', kind: 'app', col: 3, row: 1, detail: 'Kalman + CUSUM · micro-siphon' },
  { id: 'driver-risk', label: 'driver-risk', kind: 'app', col: 3, row: 2, detail: 'Harsh events · zone speed · fatigue clock' },
  { id: 'battery-guardian', label: 'battery-guardian', kind: 'app', col: 3, row: 3, detail: 'Cohort median/MAD on EV packs' },
  { id: 'health-prognostics', label: 'health-prognostics', kind: 'app', col: 3, row: 4, detail: 'Overheat ETA · J1939 DTC' },
  { id: 'load-watch', label: 'load-watch', kind: 'app', col: 3, row: 5, detail: 'Overload · unscheduled load drop' },

  { id: 'fusion-engine', label: 'fusion-engine', kind: 'app', col: 4, row: 1.5, detail: 'Dempster–Shafer · lifecycle · learning' },
  { id: 'fleet-pulse', label: 'fleet-pulse', kind: 'app', col: 4, row: 3.6, detail: 'KPIs · funnel · latency p50/p99' },

  { id: 'narrator', label: 'narrator', kind: 'app', col: 5, row: 1, detail: 'English · हिन्दी · ಕನ್ನಡ' },
  { id: 'data-utility', label: 'Data Utility', kind: 'utility', col: 5, row: 2, detail: 'Shape incidents for delivery' },

  { id: 'http-out', label: 'HTTP out · gateway', kind: 'connector-out', col: 6, row: 1.5, detail: 'incidents.ui → console' },
  { id: 'mqtt-out', label: 'MQTT out · drivers', kind: 'connector-out', col: 6, row: 2.6, detail: 'nudges → driver app' },
  { id: 'gateway', label: 'Console gateway', kind: 'connector-out', col: 6, row: 0, detail: 'Delivers incident and suppression records to the console.' },
]

export const EDGES: [string, string][] = [
  ['fleetsim', 'normalizer'],
  ['http-scenario', 'fleetsim'],
  ['normalizer', 'geofence'],
  ['normalizer', 'logger'],
  ['geofence', 'alert'],
  ['geofence', 'split'],
  ['split', 'alert'],
  ['split', 'trip-state'],
  ['split', 'fuel-forensics'],
  ['split', 'driver-risk'],
  ['split', 'battery-guardian'],
  ['split', 'health-prognostics'],
  ['split', 'load-watch'],
  ['http-dispatch', 'trip-state'],
  ['http-fuelcard', 'merge'],
  ['fuel-forensics', 'merge'],
  ['trip-state', 'fusion-engine'],
  ['fuel-forensics', 'fusion-engine'],
  ['driver-risk', 'fusion-engine'],
  ['battery-guardian', 'fusion-engine'],
  ['health-prognostics', 'fusion-engine'],
  ['load-watch', 'fusion-engine'],
  ['merge', 'fusion-engine'],
  ['alert', 'fusion-engine'],
  ['http-feedback', 'fusion-engine'],
  ['fusion-engine', 'narrator'],
  ['narrator', 'data-utility'],
  ['data-utility', 'http-out'],
  ['data-utility', 'gateway'],
  ['http-out', 'gateway'],
  ['fusion-engine', 'gateway'],
  ['narrator', 'mqtt-out'],
  ['fusion-engine', 'fleet-pulse'],
  ['alert', 'fleet-pulse'],
]

export const CANVAS_COMMAND_ROUTES = [
  { webhook: 'http-fuelcard', id: 'kafka-fuelcard', target: 'merge', label: 'Kafka · fuel cards', detail: 'prahari-source publishes raw.fuelcard to prahari_commands. Merge joins it with tank readings.' },
  { webhook: 'http-dispatch', id: 'kafka-dispatch', target: 'trip-state', label: 'Kafka · dispatches', detail: 'prahari-source publishes raw.dispatch to prahari_commands. Trip state uses it for planned routes and stops.' },
]

const WEBHOOKS = new Set(CANVAS_COMMAND_ROUTES.map((route) => route.webhook))

export const CANVAS_NODES = NODES.map((node) => {
  const route = CANVAS_COMMAND_ROUTES.find(({ webhook }) => webhook === node.id)
  if (route) return { ...node, id: route.id, label: route.label, detail: route.detail }
  if (node.id === 'fleetsim') return { ...node, label: 'prahari-source', detail: 'Simulated vehicles publish telemetry to prahari_raw and fuel cards and dispatches to prahari_commands.' }
  if (node.id === 'normalizer') return { ...node, label: 'prahari-normalize', detail: 'Reads prahari_raw, validates and deduplicates events, then publishes to prahari_normalized for investigation.' }
  return node
})

export const CANVAS_EDGES: [string, string][] = [
  ...EDGES.filter(([a, b]) => !WEBHOOKS.has(a) && !WEBHOOKS.has(b)),
  ...CANVAS_COMMAND_ROUTES.flatMap<[string, string]>(({ id, target }) => [['fleetsim', id], [id, target]]),
]

// Scripted stage paths used only by the design fixture player.
export const TRACE: Record<string, string[]> = {
  FUEL_THEFT: ['fleetsim', 'normalizer', 'geofence', 'split', 'fuel-forensics', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  MICRO_SIPHON: ['fleetsim', 'normalizer', 'geofence', 'split', 'fuel-forensics', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  SHORT_FILL: ['http-fuelcard', 'merge', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  CARGO_TAMPER: ['fleetsim', 'normalizer', 'geofence', 'split', 'load-watch', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  DRIVER_FATIGUE: ['fleetsim', 'normalizer', 'geofence', 'split', 'driver-risk', 'fusion-engine', 'narrator', 'mqtt-out'],
  CRASH: ['fleetsim', 'normalizer', 'alert', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  EV_THERMAL_PRECURSOR: ['fleetsim', 'normalizer', 'geofence', 'split', 'battery-guardian', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  BREAKDOWN_RISK: ['fleetsim', 'normalizer', 'geofence', 'split', 'health-prognostics', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
  OVERLOAD: ['fleetsim', 'normalizer', 'geofence', 'split', 'load-watch', 'fusion-engine', 'narrator', 'data-utility', 'http-out'],
}
