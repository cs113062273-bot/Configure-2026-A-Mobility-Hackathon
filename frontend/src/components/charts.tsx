import { useMemo, useRef, useState } from 'react'
import type { Incident, Playbook } from '../data/contract'
import { fmtHM } from '../lib/format'

/* ------------------------------------------------------------------ belief */

export function BeliefBar({ bel, pl, compact }: { bel: number; pl: number; compact?: boolean }) {
  return (
    <div className="belief" title={`Belief ${bel.toFixed(2)} · Plausibility ${pl.toFixed(2)}`}>
      <div className="belief-track" role="meter" aria-valuenow={bel} aria-valuemin={0} aria-valuemax={1} aria-label="Belief">
        <div className="belief-pl" style={{ width: `${pl * 100}%` }} />
        <div className="belief-bel" style={{ width: `${bel * 100}%` }} />
      </div>
      <span className="belief-v">{compact ? bel.toFixed(2) : `Bel ${bel.toFixed(2)} · Pl ${pl.toFixed(2)}`}</span>
    </div>
  )
}

/* --------------------------------------------------------------- sparkline */

export function Sparkline({ values, w = 120, h = 30, color = 'var(--brand)', min, max }: { values: number[]; w?: number; h?: number; color?: string; min?: number; max?: number }) {
  if (values.length < 2) return <svg width={w} height={h} />
  const lo = min ?? Math.min(...values)
  const hi = max ?? Math.max(...values)
  const span = hi - lo || 1
  const pts = values.map((v, i) => [(i / (values.length - 1)) * (w - 4) + 2, h - 3 - ((v - lo) / span) * (h - 6)] as const)
  const d = pts.map((p, i) => `${i ? 'L' : 'M'}${p[0].toFixed(1)},${p[1].toFixed(1)}`).join('')
  const last = pts[pts.length - 1]
  return (
    <svg width={w} height={h} aria-hidden="true">
      <path d={`${d}L${last[0]},${h}L2,${h}Z`} fill={color} opacity={0.12} />
      <path d={d} fill="none" stroke={color} strokeWidth={1.6} strokeLinejoin="round" />
      <circle cx={last[0]} cy={last[1]} r={2.6} fill={color} />
    </svg>
  )
}

/* ------------------------------------------------------- evidence timeline */

interface Panel {
  key: string
  label: string
  unit: string
  /** dashed reference series drawn in neutral ink (never a second axis) */
  ref?: { key: string; label: string }
  threshold?: { v: number; label: string }
  /** 0/1 channel shaded as a band behind the panel */
  band?: { key: string; label: string; when: 0 | 1 }
  step?: boolean
}

const PANELS: Record<Playbook, Panel[]> = {
  FUEL_THEFT: [
    { key: 'fuel_l', label: 'Fuel level', unit: 'L', band: { key: 'ign', label: 'Ignition off', when: 0 } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  MICRO_SIPHON: [
    { key: 'fuel_l', label: 'Fuel level', unit: 'L' },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  SHORT_FILL: [
    { key: 'fuel_l', label: 'Tank (sensor)', unit: 'L', ref: { key: 'card_l', label: 'Billed by card' }, step: false },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  CARGO_TAMPER: [
    { key: 'load_t', label: 'Gross load', unit: 't' },
    { key: 'deviation_km', label: 'Off-route distance', unit: 'km', threshold: { v: 1.5, label: '1.5 km rule' } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  DRIVER_FATIGUE: [
    { key: 'risk', label: 'Driver risk score', unit: '', threshold: { v: 70, label: 'High risk' } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  CRASH: [
    { key: 'accel_g', label: 'Acceleration', unit: 'g', threshold: { v: 4, label: 'Crash 4 g' } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  EV_THERMAL_PRECURSOR: [
    { key: 'module_max_c', label: 'Hottest module', unit: '°C', ref: { key: 'cohort_c', label: 'Cohort median' }, threshold: { v: 60, label: 'Baseline alarm 60 °C' } },
    { key: 'dv_mv', label: 'Cell-group spread', unit: 'mV' },
  ],
  BREAKDOWN_RISK: [
    { key: 'coolant_c', label: 'Coolant', unit: '°C', threshold: { v: 105, label: 'Overheat 105 °C' } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
  OVERLOAD: [
    { key: 'load_t', label: 'Gross weight', unit: 't', ref: { key: 'permit_t', label: 'Permit' } },
    { key: 'speed_kmh', label: 'Speed', unit: 'km/h' },
  ],
}

const W = 588
const PH = 80
const GAP = 34
const L = 44
const R = 10

function niceTicks(lo: number, hi: number, n = 3) {
  const span = hi - lo || 1
  const step0 = span / n
  const mag = 10 ** Math.floor(Math.log10(step0))
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= step0) ?? step0
  const start = Math.ceil(lo / step) * step
  const out: number[] = []
  for (let v = start; v <= hi + 1e-9; v += step) out.push(Math.round(v * 1000) / 1000)
  return out
}

/** Stacked small multiples sharing one time axis and one crosshair. */
export function EvidenceTimeline({ inc }: { inc: Incident }) {
  const panels = PANELS[inc.playbook]
  const t = inc.series.t
  const [hover, setHover] = useState<number | null>(null)
  const svgRef = useRef<SVGSVGElement>(null)
  const H = panels.length * (PH + GAP) + 8
  const x = (i: number) => L + (i / (t.length - 1)) * (W - L - R)

  const scales = useMemo(
    () =>
      panels.map((p) => {
        const vals = [...(inc.series[p.key] ?? []), ...(p.ref ? inc.series[p.ref.key] ?? [] : [])]
        if (p.threshold) vals.push(p.threshold.v)
        let lo = Math.min(...vals)
        let hi = Math.max(...vals)
        if (p.unit === 'km/h' || p.key === 'risk' || p.key === 'deviation_km' || p.key === 'accel_g') lo = 0
        const pad = (hi - lo) * 0.1 || 1
        hi += pad
        if (lo !== 0) lo -= pad
        const ticks = niceTicks(lo, hi)
        return { lo, hi, ticks }
      }),
    [inc, panels],
  )

  const onMove = (e: React.PointerEvent) => {
    const r = svgRef.current!.getBoundingClientRect()
    const px = ((e.clientX - r.left) / r.width) * W
    const i = Math.round(((px - L) / (W - L - R)) * (t.length - 1))
    setHover(i >= 0 && i < t.length ? i : null)
  }

  const timeTicks = [0, Math.floor((t.length - 1) / 2), t.length - 1]

  return (
    <div className="chart-box">
      <div className="chart-legend">
        <span><i style={{ background: 'var(--sev)' }} />Measured</span>
        {panels.some((p) => p.ref) && <span><i style={{ background: 'repeating-linear-gradient(90deg,var(--fg-1) 0 4px,transparent 4px 7px)' }} />{panels.find((p) => p.ref)!.ref!.label}</span>}
        {panels.some((p) => p.threshold) && <span><i style={{ background: 'var(--fg-3)' }} />Rule threshold</span>}
        {panels.some((p) => p.band) && <span><i className="band" style={{ background: 'rgba(143,176,255,0.16)' }} />{panels.find((p) => p.band)!.band!.label}</span>}
      </div>
      <svg ref={svgRef} viewBox={`0 0 ${W} ${H}`} width="100%" onPointerMove={onMove} onPointerLeave={() => setHover(null)} role="img" aria-label={`${inc.title}: telemetry around the incident`}>
        {panels.map((p, pi) => {
          const top = pi * (PH + GAP) + 22
          const { lo, hi, ticks } = scales[pi]
          const y = (v: number) => top + PH - ((v - lo) / (hi - lo)) * PH
          const vals = inc.series[p.key] ?? []
          const path = vals.map((v, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join('')
          const ref = p.ref ? inc.series[p.ref.key] : undefined
          const band = p.band ? inc.series[p.band.key] : undefined
          return (
            <g key={p.key}>
              {band &&
                band.map((b, i) =>
                  b === p.band!.when && i < band.length - 1 ? (
                    <rect key={i} x={x(i)} y={top} width={x(i + 1) - x(i) + 0.5} height={PH} fill="rgba(143,176,255,0.12)" />
                  ) : null,
                )}
              {ticks.map((tv) => (
                <g key={tv}>
                  <line x1={L} x2={W - R} y1={y(tv)} y2={y(tv)} stroke="var(--line)" />
                  <text x={L - 6} y={y(tv) + 3.5} textAnchor="end" fontSize={10} fill="var(--fg-2)" className="mono">{tv}</text>
                </g>
              ))}
              <text x={L} y={top - 10} fontSize={10.5} fill="var(--fg-1)" fontWeight={600}>{p.label}{p.unit ? ` (${p.unit})` : ''}</text>
              {p.threshold && (
                <g>
                  <line x1={L} x2={W - R} y1={y(p.threshold.v)} y2={y(p.threshold.v)} stroke="var(--fg-3)" strokeDasharray="2 3" />
                  <text x={W - R} y={y(p.threshold.v) + 12} textAnchor="end" fontSize={10} fill="var(--fg-2)">{p.threshold.label}</text>
                </g>
              )}
              {ref && <path d={ref.map((v, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join('')} fill="none" stroke="var(--fg-1)" strokeWidth={1.5} strokeDasharray="4 3" />}
              <path d={path} fill="none" stroke="var(--sev)" strokeWidth={2} strokeLinejoin="round" />
              {vals.length > 0 && <circle cx={x(vals.length - 1)} cy={y(vals[vals.length - 1])} r={3} fill="var(--sev)" stroke="var(--ink-0)" strokeWidth={2} />}
              {hover !== null && vals[hover] !== undefined && <circle cx={x(hover)} cy={y(vals[hover])} r={4} fill="var(--sev)" stroke="var(--ink-0)" strokeWidth={2} />}
            </g>
          )
        })}
        {timeTicks.map((i) => (
          <text key={i} x={x(i)} y={H - 3} fontSize={10} fill="var(--fg-2)" textAnchor={i === 0 ? 'start' : i === t.length - 1 ? 'end' : 'middle'} className="mono">{fmtHM(t[i])}</text>
        ))}
        {hover !== null && <line x1={x(hover)} x2={x(hover)} y1={4} y2={H - 16} stroke="var(--fg-2)" strokeWidth={1} />}
        {hover !== null && (() => {
          const bx = x(hover) > W * 0.62 ? x(hover) - 158 : x(hover) + 10
          const rows = panels.map((p) => `${p.label}: ${(inc.series[p.key]?.[hover] ?? 0).toFixed(p.unit === 'g' ? 2 : 1)} ${p.unit}`)
          if (panels[0].ref) rows.push(`${panels[0].ref.label}: ${(inc.series[panels[0].ref.key]?.[hover] ?? 0).toFixed(1)} ${panels[0].unit}`)
          return (
            <g pointerEvents="none">
              <rect x={bx} y={8} width={148} height={20 + rows.length * 15} rx={6} fill="var(--ink-3)" stroke="var(--line-2)" />
              <text x={bx + 10} y={23} fontSize={10.5} fill="var(--fg-2)" className="mono">{fmtHM(t[hover])} IST</text>
              {rows.map((r, k) => (
                <text key={k} x={bx + 10} y={39 + k * 15} fontSize={11} fill="var(--fg-0)">{r}</text>
              ))}
            </g>
          )
        })()}
      </svg>
    </div>
  )
}

/* ----------------------------------------------------- lineage waterfall */

export function LineageWaterfall({ ln }: { ln: [string, number][] }) {
  if (ln.length < 2) return null
  const t0 = ln[0][1]
  const total = ln[ln.length - 1][1] - t0 || 1
  return (
    <div className="wf">
      {ln.slice(1).map(([stage, ts], i) => {
        const prev = ln[i][1]
        const left = ((prev - t0) / total) * 100
        const width = ((ts - prev) / total) * 100
        return (
          <div className="wf-row" key={stage + i}>
            <span>{stage}</span>
            <div className="tr"><i style={{ left: `${left}%`, width: `${width}%`, background: stage === 'fusion-engine' ? 'var(--milestone)' : 'var(--brand)' }} /></div>
            <b>+{ts - prev} ms</b>
          </div>
        )
      })}
    </div>
  )
}
