import { isActive, streamPhase, useStore, type View } from '../store'
import { fmtClock, fmtInr, fmtNum } from '../lib/format'
import { simNow, simSpeed } from '../lib/clock'
import { IconCommand, IconFleet, IconLab, IconPipeline, Logo } from './Icons'

const NAV: { id: View; label: string; Icon: (p: { size?: number }) => React.ReactElement }[] = [
  { id: 'command', label: 'Command', Icon: IconCommand },
  { id: 'pipeline', label: 'Pipeline X-ray', Icon: IconPipeline },
  { id: 'fleet', label: 'Fleet', Icon: IconFleet },
  { id: 'lab', label: 'Scenario lab', Icon: IconLab },
]

export function Rail() {
  const view = useStore((s) => s.view)
  const setView = useStore((s) => s.setView)
  const escalated = useStore((s) => Object.values(s.incidents).filter((i) => i.status === 'ESCALATED').length)
  return (
    <nav className="rail" aria-label="Views">
      <Logo />
      {NAV.map(({ id, label, Icon }) => (
        <button key={id} className={`rail-btn${view === id ? ' on' : ''}`} onClick={() => setView(id)} aria-label={label} aria-current={view === id}>
          <Icon size={20} />
          {id === 'command' && escalated > 0 && <span className="rail-badge">{escalated}</span>}
          <span className="tip">{label}</span>
        </button>
      ))}
      <div className="rail-spacer" />
    </nav>
  )
}

export function TopBar() {
  const pulse = useStore((s) => s.pulse)
  const phase = useStore(streamPhase)
  const platform = useStore((s) => s.platform)
  const bus = useStore((s) => s.bus)
  const incidents = useStore((s) => s.incidents)
  const evs = pulse?.stages.find((s) => s.id === 'normalizer')?.msgs_per_s ?? 0
  const open = Object.values(incidents).filter(isActive)
  const sev = { critical: 0, high: 0, medium: 0, low: 0 }
  let atRisk = 0
  for (const incident of open) {
    sev[incident.severity]++
    atRisk += incident.impact_inr
  }
  const pillClass = phase === 'fixture' || phase === 'live' ? phase : 'reconnecting'
  const pillText = {
    fixture: 'Sample data', live: `Live · ${platform === 'condense' ? 'Condense' : bus === 'kafka' ? 'Kafka' : 'Local'}`,
    connecting: 'Connecting', reconnecting: 'Reconnecting', offline: 'Offline', 'catching-up': 'Waiting for fleet', stale: 'Fleet data delayed',
  }[phase]
  return (
    <header className="top">
      <div className="brand">
        <b>PRAHARI</b>
      </div>
      <span className={`src-pill ${pillClass}`} role="status">
        <i />
        {pillText}
      </span>
      <div className="kpis">
        <div className="kpi">
          <span className="eyebrow">{phase === 'live' ? 'Vehicles live' : 'Vehicles seen'}</span>
          <span className="v">{pulse ? fmtNum(pulse.active_vehicles) : '–'}</span>
        </div>
        <div className="kpi">
          <span className="eyebrow">Events / s</span>
          <span className="v">{fmtNum(evs)}</span>
        </div>
        <div className="kpi">
          <span className="eyebrow">Open incidents · {open.length}</span>
          <span className="sev-dots">
            <span title="Critical"><i style={{ background: 'var(--crit)' }} />{sev.critical}</span>
            <span title="High"><i style={{ background: 'var(--high)' }} />{sev.high}</span>
            <span title="Medium"><i style={{ background: 'var(--med)' }} />{sev.medium}</span>
            {sev.low > 0 && <span title="Low"><i style={{ background: 'var(--low)' }} />{sev.low}</span>}
          </span>
        </div>
        <div className="kpi">
          <span className="eyebrow">Value at risk</span>
          <span className="v">{fmtInr(atRisk)}</span>
        </div>
        <div className="kpi" title="First live incident delivery to the gateway, excluding replay">
          <span className="eyebrow">Live delivery</span>
          <span className="v">{pulse?.e2e_ms.p50 == null ? '–' : <>{fmtNum(pulse.e2e_ms.p50)}<small>{pulse.e2e_ms.n === 1 ? 'ms · 1 sample' : 'ms p50'}</small></>}</span>
        </div>
        <div className="clock" title={simSpeed() !== 1 ? `Simulated fleet clock, running ${simSpeed()}× wall time` : undefined}>
          {fmtClock(simNow())} IST{simSpeed() !== 1 && <small className="sim-x">×{simSpeed()}</small>}
        </div>
      </div>
    </header>
  )
}
