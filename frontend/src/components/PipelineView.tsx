import { useMemo, useState } from 'react'
import { useStore } from '../store'
import { CANVAS_COMMAND_ROUTES, CANVAS_EDGES, CANVAS_NODES, COLUMNS, EDGES, KIND_LABEL, NODES, type NodeKind, type PipeNode } from '../data/pipeline'
import { fmtNum } from '../lib/format'
import { LineageWaterfall, Sparkline } from './charts'
import { PLAYBOOK_META } from '../data/scenarios'

// Three categorical slots: connectors, enrichment and utilities, detector applications.
const KIND_COLOR: Record<NodeKind, string> = {
  'connector-in': '#3987e5',
  'connector-out': '#3987e5',
  prebuilt: '#d95926',
  utility: '#d95926',
  app: '#199e70',
}

const NW = 136
const NH = 62
const CX = 156
const RY = 80
const X0 = 36
const Y0 = 34

/** Sparse stages (a few messages a minute) read better per minute than as 0/s. */
const fmtRate = (r: number) => (r >= 1 ? `${fmtNum(r)}/s` : r > 0 ? `${Math.max(1, Math.round(r * 60))}/min` : '0/s')

const nodeForStamp = (stage: string) => {
  if (stage === 'alert-safety' || stage === 'alert-baseline') return 'alert'
  if (stage === 'native-http-out') return 'http-out'
  return stage === 'sim' ? 'fleetsim' : stage
}

const pos = (n: PipeNode) => ({ x: X0 + n.col * CX, y: Y0 + n.row * RY })

function edgePath(a: PipeNode, b: PipeNode) {
  const pa = pos(a)
  const pb = pos(b)
  if (b.col <= a.col) {
    // feedback edge on the left margin (scenario control → simulator)
    const x1 = pa.x
    const y1 = pa.y + NH / 2
    const x2 = pb.x
    const y2 = pb.y + NH / 2
    return `M${x1},${y1} C${x1 - 30},${y1} ${x2 - 30},${y2} ${x2},${y2}`
  }
  const x1 = pa.x + NW
  const y1 = pa.y + NH / 2
  const x2 = pb.x
  const y2 = pb.y + NH / 2
  const dx = (x2 - x1) * 0.5
  return `M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`
}

export function PipelineView() {
  const pulse = useStore((s) => s.pulse)
  const hist = useStore((s) => s.pulseHistory)
  const traceInc = useStore((s) => (s.traceIncident ? s.incidents[s.traceIncident.id] : undefined))
  const pinned = useStore((s) => s.pipelineTrace)
  const source = useStore((s) => s.source?.kind)
  const platform = useStore((s) => s.platform)
  const bus = useStore((s) => s.bus)
  const canvas = useStore((s) => s.topology === 'canvas')
  const nativeHttp = useStore((s) => s.nativeHttp)
  const [sel, setSel] = useState<string>('fusion-engine')

  const nodes = canvas ? CANVAS_NODES : NODES
  const edges = canvas ? CANVAS_EDGES : EDGES
  const stat = useMemo(() => new Map((pulse?.stages ?? []).map((s) => [s.id, s])), [pulse])
  const byId = useMemo(() => new Map(nodes.map((n) => [n.id, n])), [nodes])
  const lineage = pinned?.lineage ?? traceInc?._ln ?? []
  const brokerRecord = pinned ? pinned.brokerRecord : traceInc?.broker_record
  const hotPath = lineage.map(([stage]) => nodeForStamp(stage))
  const hotEdges = new Set<string>()
  for (let i = 0; i < hotPath.length - 1; i++) hotEdges.add(`${hotPath[i]}>${hotPath[i + 1]}`)
  const hotNodes = new Set(hotPath)
  if (canvas) {
    for (const { id, target } of CANVAS_COMMAND_ROUTES) {
      if (!hotEdges.has(`fleetsim>${target}`)) continue
      hotNodes.add(id)
      hotEdges.add(`fleetsim>${id}`)
      hotEdges.add(`${id}>${target}`)
    }
  }

  const maxRow = Math.max(...nodes.map((n) => n.row))
  const W = X0 + (COLUMNS.length - 1) * CX + NW + 8
  const H = Y0 + maxRow * RY + NH + 8
  const node = byId.get(sel) ?? byId.get('fusion-engine')!
  const selectedRoute = canvas && CANVAS_COMMAND_ROUTES.some(({ id }) => id === node.id)
  const sStat = stat.get(node.id)
  const e2e = hist.flatMap((p) => p.e2e_ms.p50 === null ? [] : [p.e2e_ms.p50])
  const selHist = hist.map((p) => p.stages.find((s) => s.id === node.id)?.msgs_per_s ?? 0)
  const graphLabel = platform === 'condense' && bus === 'kafka'
    ? `${canvas ? 'Condense Canvas' : 'Bundled Condense app'} · Kafka`
    : source === 'fixture' ? 'Sample data' : bus === 'kafka' ? 'Local Kafka' : 'Local broker'

  const placement = (n: PipeNode) => {
    if (source === 'fixture') return KIND_LABEL[n.kind]
    if (n.id === 'gateway') return 'Console gateway'
    if (nativeHttp && n.id === 'http-out') return 'Native HTTPS output'
    if (canvas && n.id === 'fleetsim') return 'Input Connector'
    if (canvas && n.id === 'normalizer') return 'Custom Transform'
    if (canvas && CANVAS_COMMAND_ROUTES.some(({ id }) => id === n.id)) return 'Kafka stream'
    return 'In-app stage'
  }

  return (
    <div className="pipe">
      <div className="pipe-canvas">
        <div className="pipe-head">
          <div>
            <h2>Pipeline X-ray</h2>
            <p>{graphLabel}</p>
          </div>
          <div className="pipe-legend">
            <span><i style={{ background: KIND_COLOR['connector-in'] }} />Inputs / outputs</span>
            <span><i style={{ background: KIND_COLOR.prebuilt }} />Enrichment / utility</span>
            <span><i style={{ background: KIND_COLOR.app }} />Custom stage</span>
            {lineage.length > 0 && <span><i className="trace-key" />Case path</span>}
          </div>
        </div>
        <svg viewBox={`0 0 ${W} ${H}`} width="100%" style={{ maxWidth: W * 1.15 }} role="img" aria-label="PRAHARI logical stage graph">
          {COLUMNS.map((c, i) => (
            <text key={c} x={X0 + i * CX} y={14} fontSize={10.5} fill="var(--fg-2)" fontWeight={600} letterSpacing="0.08em" style={{ textTransform: 'uppercase', fontFamily: 'var(--font-display)' }}>{c}</text>
          ))}
          {edges.map(([a, b]) => {
            const na = byId.get(a)!
            const nb = byId.get(b)!
            const hot = hotEdges.has(`${a}>${b}`)
            return (
              <path
                key={a + b}
                d={edgePath(na, nb)}
                className={`pedge${hot ? ' hot' : ''}`}
              />
            )
          })}
          {nodes.map((n) => {
            const p = pos(n)
            const s = stat.get(n.id)
            const color = KIND_COLOR[n.kind]
            return (
              <g
                key={n.id}
                className={`pnode${node.id === n.id ? ' on' : ''}${hotNodes.has(n.id) ? ' hot' : ''}`}
                transform={`translate(${p.x},${p.y})`}
                onClick={() => setSel(n.id)}
                tabIndex={0}
                role="button"
                aria-label={`${n.label}, ${placement(n)}`}
                onKeyDown={(e) => (e.key === 'Enter' || e.key === ' ') && setSel(n.id)}
              >
                <rect className="body" width={NW} height={NH} rx={7} />
                <rect width={3} height={NH - 14} x={0} y={7} rx={1.5} fill={color} />
                <text x={10} y={17} fontSize={9} fill={color} fontWeight={700} letterSpacing="0.06em" style={{ textTransform: 'uppercase', fontFamily: 'var(--font-display)' }}>
                  {placement(n)}
                </text>
                <text x={10} y={33} fontSize={12} fill="var(--fg-0)" fontWeight={600}>{n.label.length > 19 ? n.label.slice(0, 18) + '…' : n.label}</text>
                <text x={10} y={51} fontSize={10.5} fill="var(--fg-1)" className="mono">
                  {s ? fmtRate(s.msgs_per_s) : '–'}
                </text>
                <text x={NW - 8} y={51} fontSize={10.5} fill="var(--fg-2)" textAnchor="end" className="mono">
                  {s?.p99_ms != null ? `p99 ${s.p99_ms} ms` : ''}
                </text>
                <circle cx={NW - 10} cy={13} r={3.5} fill={s && s.errors === 0 ? 'var(--ok)' : 'var(--fg-3)'} />
              </g>
            )
          })}
        </svg>
      </div>

      <aside className="pipe-aside">
        {lineage.length > 0 && (
          <section className="pipe-trace" aria-label="Decision trace">
            <div className="sec-h">
              <h4>{pinned ? 'Selected decision' : 'Latest incident'}</h4>
              {pinned && <button className="btn sm" onClick={() => useStore.getState().inspectTrace(undefined)}>Follow latest</button>}
            </div>
            <p>{pinned?.label ?? (traceInc && `${traceInc.vehicle_label} · ${PLAYBOOK_META[traceInc.playbook].label}`)}</p>
            {brokerRecord && (
              <div className="trace-offset">
                <b className="mono">{brokerRecord.topic}</b>
                <small>Partition {brokerRecord.partition} · offset {brokerRecord.offset}</small>
              </div>
            )}
            {lineage.some(([stage]) => stage === 'native-http-out') && (
              <p>{platform === 'condense' ? 'Delivered by Condense native HTTPS output' : 'Native HTTPS callback · local rehearsal'}</p>
            )}
            <LineageWaterfall ln={lineage} />
          </section>
        )}
        <div className="big-metric">
          <div>
            <span className="eyebrow">{pulse?.e2e_ms.n === 1 ? 'First live delivery' : 'Live delivery p50'}</span>
            <b>{pulse?.e2e_ms.p50 ?? '–'}<small>ms</small></b>
          </div>
          <div>
            <span className="eyebrow">p99</span>
            <b>{pulse?.e2e_ms.n === 1 ? '–' : pulse?.e2e_ms.p99 ?? '–'}<small>ms</small></b>
          </div>
          <div style={{ gridColumn: '1 / 3' }}>
            <span className="eyebrow">{pulse?.e2e_ms.n === undefined ? 'Delivery p50' : `${fmtNum(pulse.e2e_ms.n)} live first deliveries`}</span>
            <Sparkline values={e2e} w={300} h={40} min={0} />
          </div>
        </div>

        <div className="node-detail">
          <span className="eyebrow" style={{ color: KIND_COLOR[node.kind] }}>{placement(node)}</span>
          <h3>{node.label}</h3>
          <span style={{ color: 'var(--fg-1)' }}>{node.detail}</span>
          {!selectedRoute && (
            <>
              <dl className="kv">
                <dt>Throughput</dt><dd className="mono">{sStat ? fmtRate(sStat.msgs_per_s) : '–'}</dd>
                <dt>Processing</dt><dd className="mono">{sStat?.p50_ms != null ? `p50 ${sStat.p50_ms} ms · p99 ${sStat.p99_ms} ms` : '–'}</dd>
                <dt title="Elapsed wall time from the previous stage stamp until this stage received the record">Input transit</dt><dd className="mono">{sStat?.lag == null ? '–' : `${sStat.lag} ms`}</dd>
                <dt>Errors</dt><dd className="mono">{sStat?.errors ?? '–'}</dd>
              </dl>
              {sStat?.source && <small className="muted">{sStat.source}</small>}
              <Sparkline values={selHist} w={300} h={34} min={0} color={KIND_COLOR[node.kind]} />
            </>
          )}
        </div>

        <div>
          <div className="sec-h"><h4>{canvas ? 'Stages and routes' : 'All stages'}</h4></div>
          <table className="stage-table">
            <thead>
              <tr><th>Stage</th><th>msg/s</th><th>p99 ms</th><th title="Input transit from the previous stage">Input ms</th></tr>
            </thead>
            <tbody>
              {nodes.map((n) => {
                const s = stat.get(n.id)
                return (
                  <tr key={n.id} className={node.id === n.id ? 'on' : ''} onClick={() => setSel(n.id)} style={{ cursor: 'pointer' }}>
                    <td>{n.label}</td>
                    <td>{s ? fmtRate(s.msgs_per_s) : '–'}</td>
                    <td>{s?.p99_ms ?? '–'}</td>
                    <td>{s?.lag ?? '–'}</td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      </aside>
    </div>
  )
}
