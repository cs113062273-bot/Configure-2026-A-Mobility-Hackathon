export type LonLat = [number, number]

export interface RouteGeo {
  id: string
  road: string
  name: string
  kind: 'corridor' | 'city'
  length_m: number
  coords: LonLat[]
}

export type ZoneKind = 'depot' | 'pump' | 'hotspot' | 'rough' | 'customer' | 'hospital' | 'service'

export interface ZoneGeo {
  id: string
  kind: ZoneKind
  name: string
  center: LonLat
  radius_m: number
}

export interface GeoFixture {
  attribution: string
  routes: RouteGeo[]
  zones: ZoneGeo[]
}

const R = 6371000

export function haversine(a: LonLat, b: LonLat) {
  const la1 = (a[1] * Math.PI) / 180
  const la2 = (b[1] * Math.PI) / 180
  const dla = la2 - la1
  const dlo = ((b[0] - a[0]) * Math.PI) / 180
  const h = Math.sin(dla / 2) ** 2 + Math.cos(la1) * Math.cos(la2) * Math.sin(dlo / 2) ** 2
  return 2 * R * Math.asin(Math.sqrt(h))
}

export function bearing(a: LonLat, b: LonLat) {
  const la1 = (a[1] * Math.PI) / 180
  const la2 = (b[1] * Math.PI) / 180
  const dlo = ((b[0] - a[0]) * Math.PI) / 180
  const y = Math.sin(dlo) * Math.cos(la2)
  const x = Math.cos(la1) * Math.sin(la2) - Math.sin(la1) * Math.cos(la2) * Math.cos(dlo)
  return ((Math.atan2(y, x) * 180) / Math.PI + 360) % 360
}

/** A route with cumulative distances, for O(log n) position lookup. */
export class Path {
  readonly cum: number[]
  readonly length: number
  readonly coords: LonLat[]
  constructor(coords: LonLat[]) {
    this.coords = coords
    this.cum = [0]
    for (let i = 1; i < coords.length; i++) this.cum.push(this.cum[i - 1] + haversine(coords[i - 1], coords[i]))
    this.length = this.cum[this.cum.length - 1]
  }

  /** Position and heading at distance s (metres) from the start. */
  at(s: number): { p: LonLat; heading: number } {
    const d = Math.max(0, Math.min(this.length, s))
    let lo = 0
    let hi = this.cum.length - 1
    while (hi - lo > 1) {
      const mid = (lo + hi) >> 1
      if (this.cum[mid] <= d) lo = mid
      else hi = mid
    }
    const a = this.coords[lo]
    const b = this.coords[hi]
    const seg = this.cum[hi] - this.cum[lo] || 1
    const t = (d - this.cum[lo]) / seg
    return { p: [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t], heading: bearing(a, b) }
  }
}

/** Circle polygon for a geofence, 48 vertices. */
export function circle(center: LonLat, radius_m: number, n = 48): LonLat[] {
  const out: LonLat[] = []
  const latR = radius_m / 111320
  const lonR = radius_m / (111320 * Math.cos((center[1] * Math.PI) / 180))
  for (let i = 0; i <= n; i++) {
    const a = (i / n) * Math.PI * 2
    out.push([center[0] + lonR * Math.cos(a), center[1] + latR * Math.sin(a)])
  }
  return out
}
