import type { Feedback, ScenarioRequest, SourceMessage } from './contract'

export type SourceStatus = 'connecting' | 'live' | 'reconnecting' | 'offline'

export interface DataSource {
  readonly kind: 'fixture' | 'live'
  start(emit: (m: SourceMessage) => void, status: (s: SourceStatus) => void): void
  stop(): void
  injectScenario(req: ScenarioRequest): Promise<void>
  sendFeedback(fb: Feedback): Promise<void>
  /** live only: a vehicle's recorded track, read back from Kafka by timestamp */
  replay?(vehicleId: string, from: number, to: number): Promise<ReplayTrack>
}

export interface ReplayTrack {
  vehicle_id: string
  from: number
  to: number
  /** [event time ms, lat, lon, speed km/h] */
  points: [number, number, number, number][]
}

/**
 * Connects to prahari-gateway, which relays the Condense pipeline's outputs.
 * Frames are JSON `SourceMessage`s. Commands go back over REST and the gateway
 * forwards them to Condense HTTP input connectors.
 */
export class LiveSource implements DataSource {
  readonly kind = 'live' as const
  private ws?: WebSocket
  private stopped = false
  private retry = 0
  private retryTimer?: ReturnType<typeof setTimeout>
  private readonly base: URL

  constructor(base: string | URL) {
    this.base = new URL(base, document.baseURI)
    if (!this.base.pathname.endsWith('/')) this.base.pathname += '/'
  }

  start(emit: (m: SourceMessage) => void, status: (s: SourceStatus) => void) {
    this.stopped = false
    const wsUrl = new URL('ws', this.base)
    wsUrl.protocol = wsUrl.protocol === 'https:' ? 'wss:' : 'ws:'
    const open = () => {
      if (this.stopped) return
      status(this.retry === 0 ? 'connecting' : 'reconnecting')
      const ws = new WebSocket(wsUrl)
      this.ws = ws
      ws.onopen = () => {
        this.retry = 0
        status('live')
      }
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(typeof ev.data === 'string' ? ev.data : '') as SourceMessage | SourceMessage[]
          if (Array.isArray(msg)) {
            msg.forEach(emit)
            if (msg[0]?.type === 'hello') emit({ type: 'snapshot_end' })
          } else emit(msg)
        } catch {
          // Ignore frames that are not valid JSON; the gateway logs its own errors.
        }
      }
      ws.onclose = () => {
        if (this.stopped) return
        status('reconnecting')
        this.retry++
        this.retryTimer = setTimeout(open, Math.min(10000, 500 * 2 ** this.retry))
      }
    }
    open()
  }

  stop() {
    this.stopped = true
    clearTimeout(this.retryTimer)
    this.ws?.close()
  }

  private async post(path: string, body: unknown) {
    const res = await fetch(new URL(path, this.base), {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    })
    if (!res.ok) throw new Error(`/${path} returned ${res.status}`)
  }

  injectScenario(req: ScenarioRequest) {
    return this.post('scenario', req)
  }

  sendFeedback(fb: Feedback) {
    return this.post('feedback', fb)
  }

  async replay(vehicleId: string, from: number, to: number): Promise<ReplayTrack> {
    const url = new URL('replay', this.base)
    url.search = new URLSearchParams({ vehicle_id: vehicleId, from: String(Math.round(from)), to: String(Math.round(to)) }).toString()
    const res = await fetch(url)
    if (!res.ok) throw new Error(`/replay returned ${res.status}`)
    return res.json()
  }
}
