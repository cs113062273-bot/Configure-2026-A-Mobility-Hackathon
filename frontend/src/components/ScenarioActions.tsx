import { scenarioRunStatus, scenarioWindowEnd, streamPhase, useStore } from '../store'
import type { ScenarioMeta } from '../data/scenarios'
import { IconPlay } from './Icons'

export function ScenarioActions({ scenario, secondary = false }: { scenario: ScenarioMeta; secondary?: boolean }) {
  const run = useStore((s) => s.runs.find((r) => r.scenario === scenario.id))
  const now = useStore((s) => s.wallNow)
  const phase = useStore(streamPhase)
  const canRun = phase === 'fixture' || phase === 'live'
  const incidentId = run?.result?.kind === 'incident' ? run.result.id : undefined
  const incident = useStore((s) => incidentId ? s.incidents[incidentId] : undefined)
  const vehicle = run?.label ?? run?.vehicle_id
  const status = scenarioRunStatus(run, now)
  const busy = status === 'sending' || status === 'running'
  const outcome = run?.result
  const suppression = outcome?.kind === 'suppressed' ? outcome.data : undefined
  const suppressionLineage = suppression?._ln
  const fuelCase = scenario.id === 'micro-siphon' || scenario.id === 'slosh-rough-road'
  const unexpectedFuelIncident = useStore((s) => {
    if (scenario.id !== 'slosh-rough-road' || run?.eventTs === undefined || !suppression) return undefined
    const start = run.eventTs
    const end = scenarioWindowEnd(run)
    return Object.values(s.incidents).find((i) => i.vehicle_id === run.vehicle_id &&
      (i.playbook === 'FUEL_THEFT' || i.playbook === 'MICRO_SIPHON') && i.opened_at >= start && i.opened_at <= end)
  })
  const thresholdObserved = useStore((s) => {
    if (!fuelCase || run?.eventTs === undefined) return undefined
    const start = run.eventTs
    const end = scenarioWindowEnd(run)
    return s.baselines.find((b) => b.vehicle_id === run.vehicle_id && b.rule === 'fuel_drop' && b.ts >= start && b.ts <= end)
  })
  let message = run?.error ?? ''
  if (status === 'sending') message = 'Assigning a vehicle…'
  if (status === 'running') message = run?.expectedMs
    ? `Running · about ${Math.round(run.expectedMs / 1000)} s` : 'Waiting for a decision…'
  if (status === 'running' && run?.finishedTs !== undefined) message = 'Waiting for a decision…'
  if (status === 'no-ack') message = 'Simulator did not respond.'
  if (status === 'no-decision') message = 'No decision received.'
  if (outcome) {
    let title = 'Alert suppressed'
    if (outcome.kind === 'incident') title = scenario.expect.playbook ? 'Case opened' : 'Unexpected fuel alert'
    const audit = incident?.fuel_audit
    const readings = audit ? ` · ${audit.total_l.toFixed(1)} L across ${audit.stops.length} stops` : ''
    message = `${title}${readings} · ${(outcome.latency / 1000).toFixed(1)} s`
  }
  const observedDrop = thresholdObserved?.observed?.fuel_delta_5m
  const linkedThreshold = incident?.baseline.fired || suppression?.baseline_fired
  let baselineLabel = linkedThreshold ? 'Matching threshold alert' : 'No linked threshold alert'
  if (fuelCase && phase !== 'fixture') {
    baselineLabel = thresholdObserved
      ? `Fuel-drop threshold fired${observedDrop == null ? '' : ` at ${Math.abs(observedDrop).toFixed(1)} L`}`
      : 'No fuel-drop threshold alert'
  }

  const trace = incident && outcome?.kind === 'incident'
    ? { label: `${incident.vehicle_label} · ${incident.title}`, lineage: outcome.lineage, brokerRecord: outcome.brokerRecord }
    : suppression && suppressionLineage ? { label: `${suppression.vehicle_label} · ${scenario.name} held back`, lineage: suppressionLineage, brokerRecord: suppression.broker_record }
      : undefined

  const openEvidence = () => {
    const store = useStore.getState()
    store.setView('command')
    if (incident) {
      store.selectVehicle(incident.vehicle_id)
      store.selectIncident(incident.id)
    } else if (suppression) {
      store.selectIncident(undefined)
      store.selectVehicle(suppression.vehicle_id, true)
    }
  }

  return (
    <div className="scenario-actions">
      <button className={`btn sm scenario-run${secondary ? '' : ' primary'}`} onClick={() => void useStore.getState().inject(scenario.id)}
        disabled={busy || !canRun} aria-label={`Run ${scenario.name}`}>
        <IconPlay size={12} />{outcome || (!busy && status !== 'idle') ? 'Run again' : 'Run'}
      </button>
      {(message || vehicle) && (
        <div className="scenario-status" role="status">
          {vehicle && <b className="mono">{vehicle}</b>}
          {message && <span>{message}</span>}
        </div>
      )}
      {unexpectedFuelIncident && (
        <div className="scenario-evidence">
          <span>This truck also opened a fuel case.</span>
          <button className="btn sm" onClick={() => {
            const store = useStore.getState()
            store.setView('command')
            store.selectVehicle(unexpectedFuelIncident.vehicle_id)
            store.selectIncident(unexpectedFuelIncident.id)
          }}>Review fuel incident</button>
        </div>
      )}
      {(incident || suppression) && (
        <div className="scenario-evidence">
          <button className="btn sm" onClick={openEvidence}>{incident ? 'Open evidence' : 'Show vehicle on map'}</button>
          {fuelCase && trace?.lineage.length ? <button className="btn sm" onClick={() => useStore.getState().inspectTrace(trace)}>View processing path</button> : null}
          <span className="muted">{baselineLabel}</span>
        </div>
      )}
      {suppression?.fuel_slosh && (
        <dl className="slosh-readings" aria-label="Observed fuel readings">
          <div><dt>Sensor drop</dt><dd>{suppression.fuel_slosh.raw_drop_l.toFixed(1)} L</dd></div>
          <div><dt>After filtering</dt><dd>{Math.abs(suppression.fuel_slosh.filtered_drop_l).toFixed(1)} L {suppression.fuel_slosh.filtered_drop_l < 0 ? 'higher' : 'lower'}</dd></div>
        </dl>
      )}
      {suppression && (
        <details className="scenario-suppression">
          <summary>Why it was suppressed</summary>
          <p>{suppression.reason}</p>
          {suppression.evidence?.map((item) => <div key={item.type} className="muted">{item.label}</div>)}
        </details>
      )}
    </div>
  )
}
