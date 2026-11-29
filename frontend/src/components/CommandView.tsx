import { useEffect, useMemo, useRef, useState } from 'react'
import { isActive, priority, useStore } from '../store'
import type { Incident, Playbook } from '../data/contract'
import type { GeoFixture } from '../lib/geo'
import { PLAYBOOK_META } from '../data/scenarios'
import { fmtAgo, fmtHM, fmtInr, fmtNum } from '../lib/format'
import { simNow } from '../lib/clock'
import { useWallTime } from '../lib/hooks'
import { MapView } from './MapView'
import { BeliefBar } from './charts'
import { IconClose, IconShield, PlaybookIcon } from './Icons'

export function Milestone({ place }: { place: string }) {
  const m = place.match(/^(NH-\d+) · km (\d+)/)
  if (!m) return null
  return (
    <span className="milestone" title={place}>
      <b>{m[1].replace('-', ' ')}</b>
      <span>{m[2]} km</span>
    </span>
  )
}

function IncidentCard({ inc, on, fresh }: { inc: Incident; on: boolean; fresh: boolean }) {
  const select = useStore((s) => s.selectIncident)
  const isEv = useStore((s) => s.vehicles[inc.vehicle_id]?.cls !== 'HCV' && !!s.vehicles[inc.vehicle_id])
  const active = isActive(inc)
  return (
    <button className={`inc-card sev-${inc.severity}${on ? ' on' : ''}${active ? '' : ' inactive'}${fresh ? ' fresh' : ''}`} onClick={() => select(inc.id)}>
      <div className="inc-top">
        <span className="chip sev"><PlaybookIcon playbook={inc.playbook} size={12} />{PLAYBOOK_META[inc.playbook].label}</span>
        {inc.life_safety && active && <span className="chip life">Life safety</span>}
        {inc.status !== 'OPEN' && <span className={`chip status-${inc.status}`}>{inc.status.toLowerCase()}</span>}
        <span className="ago">{fmtAgo(inc.opened_at, simNow())}</span>
      </div>
      <div className="inc-title">{inc.title}</div>
      <div className="inc-meta">
        <span className={`plate${isEv ? ' ev' : ''}`}>{inc.vehicle_label}</span>
        <span className="place">{inc.location.place}</span>
      </div>
      <div className="inc-foot">
        <BeliefBar bel={inc.belief} pl={inc.plausibility} compact />
        {inc.impact_inr > 0 && <span className="inr">{fmtInr(inc.impact_inr)}</span>}
      </div>
    </button>
  )
}

const plateKey = (text: string) => text.toLowerCase().replace(/[^a-z0-9]/g, '')
const fuelPlaybooks = new Set<Playbook>(['FUEL_THEFT', 'MICRO_SIPHON', 'SHORT_FILL'])
const matchesType = (selected: string, playbook: Playbook) => !selected || (selected === 'fuel' ? fuelPlaybooks.has(playbook) : selected === playbook)

function Queue({ list, query, kind, setQuery, setKind }: {
  list: Incident[]; query: string; kind: string; setQuery: (value: string) => void; setKind: (value: string) => void
}) {
  const now = useWallTime()
  const suppressions = useStore((s) => s.suppressions)
  const selected = useStore((s) => s.selectedIncident)
  const [filter, setFilter] = useState<'active' | 'all'>('active')
  const trace = useStore((s) => s.traceIncident)
  const visibleSuppressions = suppressions.filter((s) => matchesType(kind, s.playbook) && plateKey(s.vehicle_label).includes(plateKey(query)))
  const filtered = Boolean(query.trim() || kind)
  const active = list.filter(isActive)
  const closed = list.filter((i) => !isActive(i))
  const freshIds = new Set<string>()
  if (trace && now - trace.t < 6000) freshIds.add(trace.id)
  return (
    <aside className="side" aria-label="Incident queue">
      <div className="queue-head">
        <div className="t">
          <h2>Incidents</h2>
          <button className="btn sm" onClick={() => useStore.getState().setView('lab')}>Fuel comparison</button>
        </div>
        <div className="seg" role="group" aria-label="Filter incidents">
          <button className={filter === 'active' ? 'on' : ''} aria-pressed={filter === 'active'} onClick={() => setFilter('active')}>Open ({active.length})</button>
          <button className={filter === 'all' ? 'on' : ''} aria-pressed={filter === 'all'} onClick={() => setFilter('all')}>All incidents</button>
        </div>
        <div className="queue-filters">
          <input type="search" aria-label="Vehicle plate" placeholder="Search plate" value={query} onChange={(e) => setQuery(e.target.value)} />
          <select aria-label="Incident type" value={kind} onChange={(e) => setKind(e.target.value)}>
            <option value="">All types</option>
            <option value="fuel">All fuel cases</option>
            {Object.entries(PLAYBOOK_META).map(([id, info]) => <option key={id} value={id}>{info.label}</option>)}
          </select>
        </div>
      </div>
      <div className="queue">
        {active.map((i) => <IncidentCard key={i.id} inc={i} on={i.id === selected} fresh={freshIds.has(i.id)} />)}
        {active.length === 0 && (filter === 'active' || closed.length === 0) && (
          <div className="empty">{filtered ? 'No incidents match these filters.' : 'No open incidents.'}</div>
        )}
        {filter === 'all' && closed.length > 0 && <div className="queue-section">Handled</div>}
        {filter === 'all' && closed.map((i) => <IncidentCard key={i.id} inc={i} on={i.id === selected} fresh={false} />)}
        {visibleSuppressions.length > 0 && <div className="queue-section">Suppressed alerts</div>}
        {visibleSuppressions.sort((a, b) => Number(b.baseline_fired) - Number(a.baseline_fired) || b.ts - a.ts).slice(0, filter === 'all' ? 12 : 3).map((s) => (
          <div className="supp-row" key={s.id}>
            <IconShield size={15} />
            <div>
              <b className="mono">{s.vehicle_label}</b> · {s.reason}
              {s.fuel_slosh && <div className="muted">{s.fuel_slosh.raw_drop_l.toFixed(1)} L raw · {s.fuel_slosh.filtered_drop_l.toFixed(1)} L filtered</div>}
              <div className="muted mono" style={{ fontSize: 11, marginTop: 2 }}>{fmtHM(s.ts)}{s.baseline_fired ? ' · threshold alert' : ''}</div>
            </div>
          </div>
        ))}
      </div>
    </aside>
  )
}

function VehicleCard() {
  const id = useStore((s) => s.selectedVehicle)
  const v = useStore((s) => (id ? s.vehicles[id] : undefined))
  const incidents = useStore((s) => s.incidents)
  const select = useStore((s) => s.selectVehicle)
  const selectIncident = useStore((s) => s.selectIncident)
  const setView = useStore((s) => s.setView)
  if (!v) return null
  const open = v.open_incidents.map((i) => incidents[i]).filter((i) => i && isActive(i))
  return (
    <div className="map-overlay veh-card">
      <div className="row">
        <span className={`plate${v.cls !== 'HCV' ? ' ev' : ''}`}>{v.label}</span>
        <span className="muted" style={{ fontSize: 12 }}>{v.cls === 'HCV' ? 'Diesel HCV' : v.cls === 'EV3W' ? 'Electric 3-wheeler' : 'Electric LCV'}</span>
        <button className="close-x" onClick={() => select(undefined)} aria-label="Close vehicle card"><IconClose size={15} /></button>
      </div>
      <div className="row" style={{ justifyContent: 'flex-start', fontSize: 12.5, color: 'var(--fg-1)' }}>
        {v.driver.name} · speaks {v.driver.lang === 'hi' ? 'Hindi' : v.driver.lang === 'kn' ? 'Kannada' : 'English'}
      </div>
      <div className="mini-stats">
        <div><span className="eyebrow">State</span><b style={{ fontSize: 12, fontFamily: 'var(--font-display)', letterSpacing: '0.05em' }}>{v.state}</b></div>
        <div><span className="eyebrow">Speed</span><b>{Math.round(v.speed_kmh)}</b></div>
        <div><span className="eyebrow">{v.fuel_l !== undefined ? 'Fuel L' : 'SoC'}</span><b>{v.fuel_l !== undefined ? Math.round(v.fuel_l) : `${Math.round((v.soc ?? 0) * 100)}%`}</b></div>
        <div><span className="eyebrow">Risk</span><b style={{ color: v.risk > 70 ? 'var(--high)' : undefined }}>{v.risk}</b></div>
      </div>
      {open.map((i) => (
        <button key={i.id} className={`chip sev sev-${i.severity}`} style={{ justifySelf: 'start', cursor: 'pointer' }} onClick={() => selectIncident(i.id)}>
          <PlaybookIcon playbook={i.playbook} size={12} /> {i.title}
        </button>
      ))}
      <button className="btn sm" onClick={() => setView('fleet')}>Vehicle details</button>
    </div>
  )
}

function Funnel() {
  const f = useStore((s) => s.pulse?.funnel)
  if (!f) return null
  const rows = [
    { k: 'Raw events', v: f.raw, c: 'var(--fg-3)' },
    { k: 'Evidence', v: f.signals, c: 'var(--brand)' },
    { k: 'Incidents', v: f.incidents, c: 'var(--milestone)' },
  ]
  const lmax = Math.log10(f.raw)
  return (
    <section>
      <div className="panel-title"><h3>Signal to incident</h3><span className="muted" style={{ fontSize: 11.5 }}>log scale</span></div>
      <div className="funnel">
        {rows.map((r) => (
          <div className="funnel-row" key={r.k}>
            <span>{r.k}</span>
            <div className="funnel-bar"><i style={{ width: `${Math.max(2, (Math.log10(Math.max(1, r.v)) / lmax) * 100)}%`, background: r.c }} /></div>
            <b>{fmtNum(r.v)}</b>
          </div>
        ))}
      </div>
      <div className="ratio">
        <b>{f.incidents ? fmtNum(f.raw / f.incidents) : '–'} : 1</b>
        events per incident
      </div>
    </section>
  )
}

function IncidentReview() {
  const incidents = useStore((s) => s.incidents)
  const list = Object.values(incidents)
  const confirmed = list.filter((i) => i.status !== 'DISMISSED' && i.feedback?.verdict === 'confirm').length
  const dismissed = list.filter((i) => i.status === 'DISMISSED').length
  return (
    <section>
      <div className="panel-title"><h3>Incident review</h3></div>
      <dl className="review-counts">
        <div><dt>Unreviewed</dt><dd>{fmtNum(list.length - confirmed - dismissed)}</dd></div>
        <div><dt>Confirmed</dt><dd>{fmtNum(confirmed)}</dd></div>
        <div><dt>Dismissed</dt><dd>{fmtNum(dismissed)}</dd></div>
      </dl>
    </section>
  )
}

function Timeline() {
  useWallTime(5000)
  const incidents = useStore((s) => s.incidents)
  const select = useStore((s) => s.selectIncident)
  const [hover, setHover] = useState<Incident | null>(null)
  const box = useRef<HTMLDivElement>(null)
  const [size, setSize] = useState({ w: 600, h: 120 })
  useEffect(() => {
    const el = box.current
    if (!el) return
    const ro = new ResizeObserver(([e]) => setSize({ w: Math.max(200, e.contentRect.width), h: Math.max(90, e.contentRect.height) }))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  const now = simNow()
  const span = 60 * 60000
  const W = size.w
  const H = size.h
  const lanes = ['critical', 'high', 'medium'] as const
  const laneY = (sev: string) => 22 + Math.max(0, lanes.indexOf(sev as never)) * 28
  const x = (ts: number) => 70 + ((ts - (now - span)) / span) * (W - 84)
  const list = Object.values(incidents).filter((i) => i.opened_at > now - span)
  return (
    <section>
      <div className="panel-title"><h3>Last 60 minutes</h3>{hover && <span className="muted" style={{ fontSize: 11.5 }}>{fmtHM(hover.opened_at)} · {hover.vehicle_label} · {hover.title}</span>}</div>
      <div className="timeline" ref={box}>
        <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} role="img" aria-label="Incidents in the last hour by severity">
          {lanes.map((l) => (
            <g key={l}>
              <line x1={70} x2={W - 14} y1={laneY(l)} y2={laneY(l)} stroke="var(--line)" />
              <text x={0} y={laneY(l) + 4} fontSize={10.5} fill="var(--fg-2)" style={{ textTransform: 'capitalize' }}>{l}</text>
            </g>
          ))}
          {[60, 45, 30, 15, 0].map((m) => (
            <text key={m} x={x(now - m * 60000)} y={H - 4} fontSize={10} fill="var(--fg-3)" textAnchor={m === 0 ? 'end' : 'middle'} className="mono">{m === 0 ? 'now' : `−${m}m`}</text>
          ))}
          <line x1={x(now)} x2={x(now)} y1={8} y2={H - 16} stroke="var(--brand)" strokeOpacity={0.5} strokeDasharray="2 3" />
          {list.map((i) => (
            <g key={i.id} className={`sev-${i.severity}`} style={{ cursor: 'pointer' }} onClick={() => select(i.id)} onPointerEnter={() => setHover(i)} onPointerLeave={() => setHover(null)}>
              <circle cx={x(i.opened_at)} cy={laneY(i.severity)} r={12} fill="transparent" />
              <circle cx={x(i.opened_at)} cy={laneY(i.severity)} r={isActive(i) ? 6 : 4.5} fill={isActive(i) ? 'var(--sev)' : 'var(--ink-1)'} stroke="var(--sev)" strokeWidth={isActive(i) ? 2 : 1.5} />
            </g>
          ))}
        </svg>
      </div>
    </section>
  )
}

export function CommandView({ geo }: { geo: GeoFixture }) {
  const incidents = useStore((s) => s.incidents)
  const [query, setQuery] = useState('')
  const [kind, setKind] = useState('')
  const list = useMemo(() => Object.values(incidents).filter((i) =>
    matchesType(kind, i.playbook) && plateKey(i.vehicle_label).includes(plateKey(query))).sort(priority), [incidents, kind, query])
  const visibleIncidentIds = useMemo(() => query.trim() || kind ? new Set(list.map((i) => i.id)) : undefined, [list, kind, query])
  return (
    <div className="cmd">
      <div className="map-wrap">
        <MapView geo={geo} visibleIncidentIds={visibleIncidentIds} />
        <VehicleCard />
      </div>
      <Queue list={list} query={query} kind={kind} setQuery={setQuery} setKind={setKind} />
      <div className="band">
        <Funnel />
        <IncidentReview />
        <Timeline />
      </div>
    </div>
  )
}
