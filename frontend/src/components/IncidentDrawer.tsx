import { useEffect, useState } from 'react'
import { isActive, useStore } from '../store'
import type { Feedback, Incident, Lang } from '../data/contract'
import { PLAYBOOK_META } from '../data/scenarios'
import { fmtAgo, fmtClock, fmtInr } from '../lib/format'
import { simNow } from '../lib/clock'
import { EvidenceTimeline, LineageWaterfall, BeliefBar } from './charts'
import { IconCheck, IconClose, IconMinus, PlaybookIcon } from './Icons'
import { Milestone } from './CommandView'

const LANGS: { id: Lang; label: string }[] = [
  { id: 'en', label: 'English' },
  { id: 'hi', label: 'हिन्दी' },
  { id: 'kn', label: 'ಕನ್ನಡ' },
]

function TrackReplay() {
  const track = useStore((s) => s.track)
  const status = useStore((s) => s.trackStatus)
  const index = useStore((s) => s.replayIndex)
  const setIndex = useStore((s) => s.setReplayIndex)
  const [playing, setPlaying] = useState(false)
  useEffect(() => {
    if (!playing || !track) return
    const timer = setInterval(() => {
      const state = useStore.getState()
      if (state.replayIndex >= track.points.length - 1) setPlaying(false)
      else state.setReplayIndex(state.replayIndex + 1)
    }, 300)
    return () => clearInterval(timer)
  }, [playing, track])
  if (status === 'idle') return null
  if (!track) {
    return (
      <section className="replay-panel">
        <div className="sec-h"><h4>Kafka track replay</h4></div>
        <div className="replay-row" role="status">
          <span className="muted">{status === 'loading' ? 'Loading track…' : status === 'empty' ? 'No track for this period.' : 'Could not load the track.'}</span>
          {status === 'failed' && <button className="btn sm" onClick={() => {
            const state = useStore.getState()
            state.selectIncident(state.selectedIncident)
          }}>Retry replay</button>}
        </div>
      </section>
    )
  }
  const point = track.points[index]
  return (
    <section className="replay-panel">
      <div className="sec-h"><h4>Kafka track replay</h4><span className="muted mono">{fmtClock(point[0])} IST · {Math.round(point[3])} km/h</span></div>
      <div className="replay-row">
        <button className="btn sm" onClick={() => { if (index === track.points.length - 1) setIndex(0); setPlaying(!playing) }}>{playing ? 'Pause' : 'Play'}</button>
        <input type="range" aria-label="Recorded vehicle position" min={0} max={track.points.length - 1} value={index} onChange={(e) => { setPlaying(false); setIndex(Number(e.target.value)) }} />
        <span className="muted mono">{index + 1}/{track.points.length}</span>
      </div>
    </section>
  )
}

function FuelAudit({ audit }: { audit: NonNullable<Incident['fuel_audit']> }) {
  const track = useStore((s) => s.track)
  const setIndex = useStore((s) => s.setReplayIndex)
  const reference = 20
  const scale = Math.max(reference, ...audit.stops.map((stop) => stop.loss_l)) * 1.1
  return (
    <section className="fuel-audit" aria-label="Fuel loss by stop">
      <div className="sec-h">
        <h4>Fuel loss by stop</h4>
        <span className="muted">20 L reference</span>
      </div>
      <div className="fuel-audit-total" title="The total is calculated before individual stop readings are rounded.">
        <b>{audit.total_l.toFixed(1)} L</b> lost across {audit.stops.length} stops
      </div>
      <ol>
        {audit.stops.map((stop, i) => {
          const points = track?.points ?? []
          const index = points.reduce((closest, point, n) => Math.abs(point[0] - stop.ended_at) < Math.abs(points[closest][0] - stop.ended_at) ? n : closest, 0)
          const replayable = points.length > 0 && Math.abs(points[index][0] - stop.ended_at) <= 90_000
          return (
            <li key={stop.episode_id}>
              <span>Stop {i + 1}<small className="muted mono">{fmtClock(stop.ended_at)} IST</small></span>
              <div className="fuel-audit-bar" aria-hidden="true">
                <i style={{ width: `${stop.loss_l / scale * 100}%` }} />
                <b style={{ left: `${reference / scale * 100}%` }} />
              </div>
              <strong className="mono">{stop.loss_l.toFixed(1)} L</strong>
              {replayable && <button className="btn sm" onClick={() => {
                const [, lat, lon] = points[index]
                setIndex(index)
                useStore.getState().flyTo(lat, lon, 12.5)
              }} aria-label={`Seek replay to stop ${i + 1}`}>Seek replay</button>}
            </li>
          )
        })}
      </ol>
    </section>
  )
}

export function IncidentDrawer() {
  const id = useStore((s) => s.selectedIncident)
  const inc = useStore((s) => (id ? s.incidents[id] : undefined))
  const vehicle = useStore((s) => (inc ? s.vehicles[inc.vehicle_id] : undefined))
  const close = () => useStore.getState().selectIncident(undefined)
  const feedback = useStore((s) => s.feedback)
  const [lang, setLang] = useState<Lang>('en')
  const [feedbackError, setFeedbackError] = useState<{ id: string; verdict: Feedback['verdict']; message: string }>()
  const [pending, setPending] = useState<{ id: string; verdict: Feedback['verdict'] }>()

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && close()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])
  useEffect(() => {
    if (!pending || pending.id !== id) return
    if (pending.verdict === inc?.feedback?.verdict) {
      setPending(undefined)
      return
    }
    const timer = setTimeout(() => {
      setPending(undefined)
      setFeedbackError({ ...pending, message: 'The pipeline has not confirmed your response. You can retry.' })
    }, 12000)
    return () => clearTimeout(timer)
  }, [pending, id, inc?.feedback?.verdict])

  if (!inc) return null
  const active = isActive(inc)
  const totalMass = inc.evidence.reduce((a, e) => a + e.mass, 0) || 1

  const waiting = pending?.id === inc.id && pending.verdict !== inc.feedback?.verdict
  const acknowledged = inc.feedback?.verdict === 'ack'
  const verdictLabel = { ack: 'Acknowledged by operator', confirm: 'Confirmed by operator', dismiss: 'Dismissed by operator' }
  const act = async (verdict: Feedback['verdict']) => {
    setPending({ id: inc.id, verdict })
    setFeedbackError(undefined)
    try {
      await feedback(inc.id, verdict)
    } catch {
      setPending(undefined)
      setFeedbackError({ id: inc.id, verdict, message: 'Feedback could not be sent. Try again.' })
    }
  }

  return (
    <>
      <div className="drawer-scrim" onClick={close} />
      <aside className={`drawer sev-${inc.severity}`} role="dialog" aria-label={inc.title}>
        <header className="drawer-head">
          <div className="row">
            <span className="chip sev"><PlaybookIcon playbook={inc.playbook} size={12} />{PLAYBOOK_META[inc.playbook].label}</span>
            <span className={`chip status-${inc.status}`}>{inc.status.toLowerCase()}</span>
            {inc.life_safety && <span className="chip life">Life safety</span>}
            <span className="muted mono" style={{ fontSize: 11.5, marginLeft: 'auto' }}>{inc.id} · rev {inc.rev}</span>
            <button className="close-x" onClick={close} aria-label="Close incident"><IconClose size={16} /></button>
          </div>
          <h2>{inc.title}</h2>
          <div className="row" style={{ color: 'var(--fg-1)', fontSize: 12.5 }}>
            <span className={`plate${vehicle && vehicle.cls !== 'HCV' ? ' ev' : ''}`}>{inc.vehicle_label}</span>
            <Milestone place={inc.location.place} />
            <span>{inc.location.place}</span>
            <span className="muted">· opened {fmtClock(inc.opened_at)} IST ({fmtAgo(inc.opened_at, simNow())})</span>
          </div>
        </header>

        <div className="drawer-body">
          <div className="stat-row">
            <div>
              <span className="eyebrow">Confidence</span>
              <BeliefBar bel={inc.belief} pl={inc.plausibility} compact />
              <small>Plausibility {inc.plausibility.toFixed(2)} · conflict {inc.conflict.toFixed(2)}</small>
            </div>
            <div>
              <span className="eyebrow">Impact</span>
              <b>{inc.impact_inr > 0 ? fmtInr(inc.impact_inr) : inc.life_safety ? 'Life safety' : '–'}</b>
              {inc.impact_inr > 0 && <small>{inc.impact_basis}</small>}
            </div>
            <div>
              <span className="eyebrow">First live delivery</span>
              <b>{inc.latency_ms ?? '–'}{inc.latency_ms !== null && <span style={{ fontSize: 12, color: 'var(--fg-2)' }}> ms</span>}</b>
              <small>{inc.latency_ms === null ? 'No live sample' : 'Evidence to gateway'}</small>
            </div>
            <div>
              <span className="eyebrow">Baseline</span>
              <b style={{ fontSize: 14, color: 'var(--fg-1)' }}>{inc.baseline.fired ? 'Linked alert' : 'No linked alert'}</b>
              <small>{inc.baseline.rule}</small>
            </div>
          </div>

          <section>
            <div className="sec-h">
              <h4>What happened</h4>
              <div className="seg" role="group" aria-label="Narrative language">
                {LANGS.map((l) => (
                  <button key={l.id} className={lang === l.id ? 'on' : ''} aria-pressed={lang === l.id} onClick={() => setLang(l.id)}>{l.label}</button>
                ))}
              </div>
            </div>
            <p className="narr" lang={lang}>{inc.narrative[lang]}</p>
          </section>

          <section className="action-box">
            <span className="eyebrow" style={{ color: 'var(--brand)' }}>{inc.resolution ? 'Case resolution' : 'Recommended action'}</span>
            <p>{inc.resolution ?? inc.action.label}</p>
            {acknowledged && active && <small className="muted">Acknowledged · investigation open</small>}
          </section>

          {inc.fuel_audit && <FuelAudit audit={inc.fuel_audit} />}

          <section>
            <div className="sec-h">
              <h4>Evidence</h4>
            </div>
            <div className="ev-list">
              {inc.evidence.map((e) => (
                <div className="ev-item" key={e.type + e.ts}>
                  <div className="lbl">
                    <span>{e.label}</span>
                    <small>{e.type} · {e.source} · {fmtClock(e.ts)}</small>
                  </div>
                  <div className="mass" title={`effective mass ${e.mass}; reliability α ${e.alpha}`}>
                    <u style={{ width: `${e.mass * 100}%` }} />
                    <i style={{ width: `${e.mass * 100}%` }} />
                  </div>
                  <span className="m">{Math.round((e.mass / totalMass) * 100)}%</span>
                </div>
              ))}
            </div>
            {inc.vetoes.map((v) => (
              <div key={v.type} className={`veto${v.applied ? ' applied' : ''}`}>
                {v.applied ? <IconCheck size={14} /> : <IconMinus size={14} />}
                <span>{v.label}</span>
              </div>
            ))}
          </section>

          <section>
            <div className="sec-h"><h4>Sensor readings</h4></div>
            <EvidenceTimeline inc={inc} />
          </section>

          <TrackReplay key={id} />

          <section>
            <div className="sec-h">
              <h4>Processing path</h4>
              {inc._ln.length > 0 && <button className="btn sm" onClick={() => useStore.getState().inspectTrace({
                label: `${inc.vehicle_label} · ${inc.title}`, lineage: inc._ln, brokerRecord: inc.broker_record,
              })}>Inspect in Pipeline X-ray</button>}
            </div>
            <LineageWaterfall ln={inc._ln} />
          </section>
        </div>

        <footer className="drawer-foot">
          {waiting ? <span className="muted" role="status">Waiting for the pipeline to acknowledge feedback…</span> : active ? (
            <>
              {!acknowledged && <button className="btn primary" onClick={() => act('ack')}>Acknowledge</button>}
              <button className="btn ok" onClick={() => act('confirm')}><IconCheck size={15} />Confirm</button>
              <button className="btn danger" onClick={() => act('dismiss')}>Dismiss as false alarm</button>
            </>
          ) : (
            <span className="muted">{inc.feedback ? verdictLabel[inc.feedback.verdict] : `This incident is ${inc.status.toLowerCase()}.`}</span>
          )}
          <span className="spacer" />
          <button className="btn sm" onClick={() => useStore.getState().flyTo(inc.location.lat, inc.location.lon, 13.5)}>Show on map</button>
        </footer>
        {feedbackError?.id === inc.id && feedbackError.verdict !== inc.feedback?.verdict && pending?.id !== inc.id && active && <div className="toast" role="status">{feedbackError.message}</div>}
      </aside>
    </>
  )
}
