import { useState } from 'react'
import { scenarioRunStatus, streamPhase, useStore } from '../store'
import { FUEL_COMPARISON, SCENARIOS, PLAYBOOK_META, type ScenarioMeta } from '../data/scenarios'
import fuelRecord from '../data/fuel-comparison-canvas.json'
import { fmtClock } from '../lib/format'
import { IconPlay, IconShield, PlaybookIcon } from './Icons'
import { ScenarioActions } from './ScenarioActions'

function ScenarioCard({ s, comparison = false }: { s: ScenarioMeta; comparison?: boolean }) {
  return (
    <article className="scn">
      <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
        {s.expect.playbook ? <span className="chip"><PlaybookIcon playbook={s.expect.playbook} size={12} />{PLAYBOOK_META[s.expect.playbook].short}</span> : <span className="chip"><IconShield size={12} />Suppression</span>}
        <span className="chip">{s.needs === 'ANY_EV' ? 'EV' : 'Diesel'}</span>
      </div>
      <h3>{s.name}</h3>
      <p>{s.story}</p>
      {!comparison && <div className="scn-out">
        <div className="p"><span className="k">Expected result</span>{s.expect.text}</div>
        <div><span className="k">Threshold rule</span><span className={`out-${s.baseline.outcome}`}>{s.baseline.text}</span></div>
      </div>}
      <ScenarioActions scenario={s} secondary={comparison} />
    </article>
  )
}

function RecordedComparison() {
  const { total_l: loss, stops } = fuelRecord.micro_siphon.fuel_audit
  const { raw_drop_l: raw, filtered_drop_l: filtered } = fuelRecord.fuel_slosh.measurements
  return (
    <section className="recorded-comparison" aria-labelledby="recorded-comparison-title">
      <div className="recorded-comparison-head">
        <h4 id="recorded-comparison-title">Local Kafka run · {fuelRecord.release}</h4>
        <a href="https://github.com/cs113062273-bot/Configure-2026-A-Mobility-Hackathon/blob/main/frontend/src/data/fuel-comparison-canvas.json" target="_blank" rel="noreferrer">View records ↗</a>
      </div>
      <div className="recorded-comparison-grid">
        <div>
          <b>Repeated fuel loss</b>
          <p><strong>{loss.toFixed(1)} L</strong> across {stops.length} stops</p>
          <small>{stops.map(({ loss_l }) => `${loss_l.toFixed(1)} L`).join(' · ')}</small>
        </div>
        <div>
          <b>Rough-road alert suppressed</b>
          <p><strong>{filtered.toFixed(1)} L</strong> filtered loss · {raw.toFixed(1)} L raw drop</p>
        </div>
      </div>
    </section>
  )
}

function Phone() {
  const nudges = useStore((s) => s.nudges)
  const vehicles = useStore((s) => s.vehicles)
  const latest = nudges[0]
  const v = latest ? vehicles[latest.vehicle_id] : undefined
  return (
    <div className="phone" aria-label="Driver alerts">
      <div className="phone-screen">
        {v && <div className="muted" style={{ fontSize: 12, padding: '0 4px' }}>{v.label} · {v.driver.name}</div>}
        {nudges.slice(0, 3).map((n) => (
          <div key={n.ts + n.vehicle_id} className={`nudge ${n.level}`}>
            <p lang={n.lang}>{n.text}</p>
            <small>{fmtClock(n.ts)}{n.via ? ` · ${n.via}` : ''}</small>
          </div>
        ))}
        {nudges.length === 0 && <div className="muted" style={{ fontSize: 13, padding: '24px 6px' }}>Run Driver fatigue to see an alert.</div>}
      </div>
    </div>
  )
}

export function ScenarioLab() {
  const runs = useStore((s) => s.runs)
  const now = useStore((s) => s.wallNow)
  const phase = useStore(streamPhase)
  const connected = phase === 'fixture' || phase === 'live'
  const [runningAll, setRunningAll] = useState(false)
  const latest = new Map<string, (typeof runs)[number]>()
  for (const run of runs) if (!latest.has(run.scenario)) latest.set(run.scenario, run)
  const comparing = FUEL_COMPARISON.some((scenario) => {
    const status = scenarioRunStatus(latest.get(scenario.id), now)
    return status === 'sending' || status === 'running'
  })
  const compare = () => {
    const inject = useStore.getState().inject
    void Promise.all(FUEL_COMPARISON.map((scenario) => inject(scenario.id)))
  }
  const runAll = async () => {
    setRunningAll(true)
    try {
      const inject = useStore.getState().inject
      for (const s of SCENARIOS) {
        await inject(s.id)
        await new Promise((res) => setTimeout(res, 1600))
      }
    } finally {
      setRunningAll(false)
    }
  }
  return (
    <div className="lab">
      <div className="lab-main">
        <div className="lab-head">
          <div>
            <h2>Scenario lab</h2>
          </div>
          <button className="btn" onClick={runAll} disabled={runningAll || !connected}><IconPlay size={14} />{runningAll ? 'Starting cases…' : 'Run all cases'}</button>
        </div>
        <section className="fuel-comparison" aria-labelledby="fuel-comparison-title">
          <div className="fuel-comparison-head">
            <div>
              <h3 id="fuel-comparison-title">Fuel cases</h3>
              <p>Allow about two minutes for the three-stop case at 20× speed.</p>
            </div>
            <button className="btn primary" onClick={compare} disabled={!connected || comparing || runningAll}><IconPlay size={14} />Run fuel comparison</button>
          </div>
          <div className="fuel-comparison-grid">
            {FUEL_COMPARISON.map((s) => <ScenarioCard key={s.id} s={s} comparison />)}
          </div>
          {!FUEL_COMPARISON.every((scenario) => latest.get(scenario.id)?.result) && <RecordedComparison />}
        </section>
        <div className="scn-grid">
          {SCENARIOS.filter((scenario) => !FUEL_COMPARISON.includes(scenario)).map((s) => <ScenarioCard key={s.id} s={s} />)}
        </div>
      </div>
      <aside className="lab-aside">
        <section>
          <div className="sec-h"><h4>Driver alerts</h4></div>
          <Phone />
        </section>
      </aside>
    </div>
  )
}
