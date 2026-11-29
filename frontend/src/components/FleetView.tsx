import { useEffect, useMemo, useRef, useState } from 'react'
import { isActive, useStore } from '../store'
import type { VehicleState } from '../data/contract'
import type { GeoFixture } from '../lib/geo'
import { PLAYBOOK_META } from '../data/scenarios'
import { fmtAgo } from '../lib/format'
import { simNow } from '../lib/clock'
import { Sparkline } from './charts'
import { IconSearch, PlaybookIcon } from './Icons'

type SortKey = 'label' | 'route' | 'state' | 'speed' | 'energy' | 'risk' | 'inc'
const STATE_COLOR: Record<string, string> = { MOVING: 'var(--ok)', STOPPED: 'var(--med)', IDLING: 'var(--med)', PARKED: 'var(--fg-3)', CHARGING: 'var(--brand)' }

function Gauge({ value, max, label, unit, warn }: { value: number; max: number; label: string; unit: string; warn?: number }) {
  const r = 34
  const c = Math.PI * r
  const k = Math.max(0, Math.min(1, value / max))
  const color = warn !== undefined && value >= warn ? 'var(--high)' : 'var(--brand)'
  return (
    <div className="gauge">
      <svg width={92} height={56} viewBox="0 0 92 56" aria-label={`${label} ${value} ${unit}`}>
        <path d="M12,50 A34,34 0 0 1 80,50" fill="none" stroke="var(--ink-3)" strokeWidth={7} strokeLinecap="round" />
        <path d="M12,50 A34,34 0 0 1 80,50" fill="none" stroke={color} strokeWidth={7} strokeLinecap="round" strokeDasharray={`${c * k} ${c}`} />
        <text x={46} y={48} textAnchor="middle" fontSize={17} fontWeight={700} fill="var(--fg-0)" className="mono">{Math.round(value)}</text>
      </svg>
      <span className="eyebrow">{label}{unit ? ` · ${unit}` : ''}</span>
    </div>
  )
}

/** Sequential single-hue ramp (dark surface): cool ink → hot orange. */
function heat(t: number) {
  const k = Math.max(0, Math.min(1, (t - 28) / 26))
  const l = 32 + k * 36
  const c = 0.04 + k * 0.15
  return `oklch(${l}% ${c} 45)`
}

function Twin({ v, geo }: { v: VehicleState; geo: GeoFixture }) {
  const incidents = useStore((s) => s.incidents)
  const setView = useStore((s) => s.setView)
  const selectVehicle = useStore((s) => s.selectVehicle)
  const selectIncident = useStore((s) => s.selectIncident)
  const [h, setHistory] = useState({ risk: [v.risk], speed: [v.speed_kmh] })
  useEffect(() => useStore.subscribe((state, previous) => {
    const next = state.vehicles[v.vehicle_id]
    if (next && next.ts !== previous.vehicles[v.vehicle_id]?.ts) {
      setHistory((old) => ({ risk: [...old.risk, next.risk].slice(-120), speed: [...old.speed, next.speed_kmh].slice(-120) }))
    }
  }), [v.vehicle_id])
  const route = geo.routes.find((r) => r.id === v.route_id)
  const mine = Object.values(incidents).filter((i) => i.vehicle_id === v.vehicle_id).sort((a, b) => b.opened_at - a.opened_at)
  const isEv = v.cls !== 'HCV'
  const energy = isEv ? (v.soc ?? 0) * 100 : ((v.fuel_l ?? 0) / (v.tank_l ?? 1)) * 100
  const permitAxle = (v.permit_gvw_kg ?? 0) / 4
  return (
    <aside className="twin" aria-label={`Vehicle ${v.label}`}>
      <div className="twin-head">
        <div className="row">
          <span className={`plate${isEv ? ' ev' : ''}`} style={{ fontSize: 15 }}>{v.label}</span>
          <span className="state-dot" style={{ fontSize: 12 }}><i style={{ background: STATE_COLOR[v.state] }} />{v.state.toLowerCase()}</span>
          <span style={{ marginLeft: 'auto' }}>
            <button className="btn sm" onClick={() => { setView('command'); selectVehicle(v.vehicle_id, true) }}>Show on map</button>
          </span>
        </div>
        <h2>{isEv ? (v.cls === 'EV3W' ? 'Electric 3-wheeler' : 'Electric LCV') : 'Diesel heavy truck'}</h2>
        <div className="muted">{route?.road} {route?.name} · {v.driver.name}, prefers {v.driver.lang === 'hi' ? 'Hindi' : v.driver.lang === 'kn' ? 'Kannada' : 'English'}</div>
      </div>

      <div className="gauges">
        <Gauge value={v.speed_kmh} max={isEv ? 60 : 100} label="Speed" unit="km/h" warn={isEv ? 50 : 80} />
        <Gauge value={energy} max={100} label={isEv ? 'State of charge' : 'Fuel'} unit="%" />
        <Gauge value={v.risk} max={100} label="Driver risk" unit="" warn={70} />
      </div>

      <section>
        <div className="sec-h"><h4>Last {h.risk.length} s</h4><span className="muted" style={{ fontSize: 11.5 }}>risk score · speed</span></div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 10 }}>
          <Sparkline values={h.risk} w={240} h={44} min={0} max={100} color="var(--high)" />
          <Sparkline values={h.speed} w={240} h={44} min={0} color="var(--brand)" />
        </div>
      </section>

      {isEv && v.module_temp_c && (
        <section>
          <div className="sec-h">
            <h4>Battery modules</h4>
            <span className="muted mono" style={{ fontSize: 11.5 }}>max {Math.max(...v.module_temp_c).toFixed(1)} °C · spread {(Math.max(...(v.cell_group_mv ?? [0])) - Math.min(...(v.cell_group_mv ?? [0])))} mV</span>
          </div>
          <div className="heat" role="img" aria-label="Module temperatures">
            {v.module_temp_c.map((t, i) => (
              <div key={i} style={{ background: heat(t), color: t > 44 ? '#140a02' : 'var(--fg-0)' }} title={`Module ${i + 1}: ${t} °C, ${v.cell_group_mv?.[i]} mV`}>{Math.round(t)}°</div>
            ))}
          </div>
        </section>
      )}

      {!isEv && v.axle_load_kg && (
        <section>
          <div className="sec-h">
            <h4>Axle loads</h4>
            <span className="muted mono" style={{ fontSize: 11.5 }}>gross {(v.axle_load_kg.reduce((a, b) => a + b, 0) / 1000).toFixed(1)} t / permit {((v.permit_gvw_kg ?? 0) / 1000).toFixed(0)} t · coolant {v.coolant_c} °C</span>
          </div>
          <div className="axles">
            {v.axle_load_kg.map((kg, i) => (
              <div className="axle" key={i}>
                <span>Axle {i + 1}</span>
                <b>{(kg / 1000).toFixed(1)} t</b>
                <span className="meter" style={{ width: '100%', margin: 0 }}><i style={{ width: `${Math.min(100, (kg / (i === 0 ? permitAxle * 0.6 : permitAxle * 1.12)) * 100)}%`, background: 'var(--brand)' }} /></span>
              </div>
            ))}
          </div>
        </section>
      )}

      <section>
        <div className="sec-h"><h4>Incidents today</h4></div>
        {mine.length === 0 && <div className="muted">No incidents today.</div>}
        <div style={{ display: 'grid', gap: 6 }}>
          {mine.map((i) => (
            <button key={i.id} className={`inc-card sev-${i.severity}${isActive(i) ? '' : ' inactive'}`} onClick={() => { setView('command'); selectIncident(i.id) }}>
              <div className="inc-top">
                <span className="chip sev"><PlaybookIcon playbook={i.playbook} size={12} />{PLAYBOOK_META[i.playbook].label}</span>
                <span className={`chip status-${i.status}`}>{i.status.toLowerCase()}</span>
                <span className="ago">{fmtAgo(i.opened_at, simNow())}</span>
              </div>
              <div className="inc-title">{i.title}</div>
            </button>
          ))}
        </div>
      </section>
    </aside>
  )
}

export function FleetView({ geo }: { geo: GeoFixture }) {
  const list = useStore((s) => s.vehicleList)
  const incidents = useStore((s) => s.incidents)
  const selected = useStore((s) => s.selectedVehicle)
  const selectVehicle = useStore((s) => s.selectVehicle)
  const sel = useStore((s) => (s.selectedVehicle ? s.vehicles[s.selectedVehicle] : undefined))
  const [q, setQ] = useState('')
  const [cls, setCls] = useState<'all' | 'HCV' | 'EV' | 'inc'>('all')
  const [sort, setSort] = useState<{ k: SortKey; dir: 1 | -1 }>({ k: 'inc', dir: -1 })
  const routes = useMemo(() => new Map(geo.routes.map((r) => [r.id, r])), [geo])

  // Throttle table re-render to once per 2 s; the map stays at full rate.
  const [snap, setSnap] = useState(list)
  const lastSnap = useRef(0)
  useEffect(() => {
    if (Date.now() - lastSnap.current > 2000 || snap.length === 0) {
      lastSnap.current = Date.now()
      setSnap(list)
    }
  }, [list, snap.length])

  useEffect(() => {
    if (!selected && snap.length) {
      const withInc = snap.find((v) => v.open_incidents.some((i) => incidents[i] && isActive(incidents[i])))
      selectVehicle((withInc ?? snap[0]).vehicle_id)
    }
  }, [selected, snap, incidents, selectVehicle])

  const openCount = (v: VehicleState) => v.open_incidents.filter((i) => incidents[i] && isActive(incidents[i])).length
  const energy = (v: VehicleState) => (v.cls === 'HCV' ? (v.fuel_l ?? 0) / (v.tank_l ?? 1) : v.soc ?? 0)
  const rows = snap
    .filter((v) => (cls === 'all' ? true : cls === 'HCV' ? v.cls === 'HCV' : cls === 'EV' ? v.cls !== 'HCV' : openCount(v) > 0))
    .filter((v) => !q || (v.label + v.driver.name + (routes.get(v.route_id)?.name ?? '')).toLowerCase().includes(q.toLowerCase()))
    .sort((a, b) => {
      const val = (v: VehicleState): number | string => {
        switch (sort.k) {
          case 'label': return v.label
          case 'route': return routes.get(v.route_id)?.name ?? ''
          case 'state': return v.state
          case 'speed': return v.speed_kmh
          case 'energy': return energy(v)
          case 'risk': return v.risk
          case 'inc': return openCount(v) * 1000 + v.risk
        }
      }
      const x = val(a)
      const y = val(b)
      return (x < y ? -1 : x > y ? 1 : 0) * sort.dir
    })
  const th = (k: SortKey, label: string, right = false) => (
    <th className={right ? 'r' : ''} onClick={() => setSort((s) => ({ k, dir: s.k === k ? (s.dir === 1 ? -1 : 1) : k === 'label' || k === 'route' ? 1 : -1 }))} aria-sort={sort.k === k ? (sort.dir === 1 ? 'ascending' : 'descending') : 'none'}>
      {label}{sort.k === k ? (sort.dir === 1 ? ' ↑' : ' ↓') : ''}
    </th>
  )

  return (
    <div className="fleet">
      <div className="fleet-list">
        <div className="fleet-tools">
          <h2>Fleet</h2>
          <label className="search">
            <IconSearch size={15} />
            <input id="fleet-search" placeholder="Plate, driver or route" value={q} onChange={(e) => setQ(e.target.value)} />
          </label>
          <div className="seg" role="group" aria-label="Vehicle filter">
            {(['all', 'HCV', 'EV', 'inc'] as const).map((c) => (
              <button key={c} className={cls === c ? 'on' : ''} onClick={() => setCls(c)}>{c === 'all' ? 'All' : c === 'HCV' ? 'Diesel trucks' : c === 'EV' ? 'EVs' : 'With incidents'}</button>
            ))}
          </div>
          <span className="muted num" style={{ marginLeft: 'auto' }}>{rows.length} vehicles</span>
        </div>
        <div className="table-wrap">
          <table className="fleet-table">
            <thead>
              <tr>
                {th('label', 'Vehicle')}
                {th('route', 'Route')}
                <th>Driver</th>
                {th('state', 'State')}
                {th('speed', 'Speed', true)}
                {th('energy', 'Fuel / SoC')}
                {th('risk', 'Risk', true)}
                {th('inc', 'Open', true)}
              </tr>
            </thead>
            <tbody>
              {rows.map((v) => {
                const e = energy(v)
                const n = openCount(v)
                const rt = routes.get(v.route_id)
                return (
                  <tr key={v.vehicle_id} className={selected === v.vehicle_id ? 'on' : ''} onClick={() => selectVehicle(v.vehicle_id)}>
                    <td className="mono"><span className={`plate${v.cls !== 'HCV' ? ' ev' : ''}`} style={{ fontSize: 11.5 }}>{v.label}</span></td>
                    <td className="route" title={rt?.name}>{rt?.road === 'City' ? '' : `${rt?.road} `}{rt?.name}</td>
                    <td>{v.driver.name}</td>
                    <td><span className="state-dot"><i style={{ background: STATE_COLOR[v.state] }} />{v.state.toLowerCase()}</span></td>
                    <td className="r mono">{Math.round(v.speed_kmh)} km/h</td>
                    <td><span className="meter"><i style={{ width: `${e * 100}%`, background: e < 0.2 ? 'var(--high)' : 'var(--brand)' }} /></span><span className="mono">{Math.round(e * 100)}%</span></td>
                    <td className="r mono" style={{ color: v.risk > 70 ? 'var(--high)' : undefined }}>{v.risk}</td>
                    <td className="r mono" style={{ color: n ? 'var(--high)' : 'var(--fg-3)' }}>{n || '·'}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </div>
      {sel ? <Twin key={sel.vehicle_id} v={sel} geo={geo} /> : <aside className="twin"><div className="empty">Select a vehicle to see its twin.</div></aside>}
    </div>
  )
}
