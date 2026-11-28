// Synthetic fleet roster for the fixture player. Deterministic (seeded).
import type { Lang, VehicleClass } from '../contract'
import type { RouteGeo } from '../../lib/geo'

export function rng(seed: number) {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const DRIVERS: [string, Lang][] = [
  ['Ramesh Gowda', 'kn'], ['Suresh Kumar', 'hi'], ['Mohammed Irfan', 'hi'], ['Manjunath B', 'kn'],
  ['Venkatesh R', 'kn'], ['Harpreet Singh', 'hi'], ['Arjun Yadav', 'hi'], ['Shivakumar H', 'kn'],
  ['Prakash Naik', 'kn'], ['Santosh Patil', 'kn'], ['Ravi Teja', 'en'], ['Lakshmi N', 'kn'],
  ['Imran Pasha', 'hi'], ['Basavaraj M', 'kn'], ['Dinesh Chauhan', 'hi'], ['Kiran Shetty', 'kn'],
  ['Anil Verma', 'hi'], ['Nagaraj K', 'kn'], ['Joseph D’Souza', 'en'], ['Rajesh Kumar', 'hi'],
  ['Mahesh Hegde', 'kn'], ['Sunil Rathod', 'hi'], ['Chandru S', 'kn'], ['Farooq Ahmed', 'hi'],
  ['Girish Rao', 'kn'], ['Vijay Pal', 'hi'], ['Puttaswamy', 'kn'], ['Deepa M', 'kn'],
  ['Sanjay Mishra', 'hi'], ['Raghu Prasad', 'kn'], ['Ashok Kumar', 'hi'], ['Yashwanth', 'kn'],
]

const HCV_RTO = ['KA-01', 'KA-02', 'KA-04', 'KA-05', 'KA-06', 'KA-07', 'KA-09', 'KA-41', 'KA-52', 'TN-70']
const EV_RTO = ['KA-01', 'KA-03', 'KA-05', 'KA-51', 'KA-53']
const LETTERS = 'ABCDEFGHJKLMNPRSTUVWXYZ'

export interface RosterVehicle {
  vehicle_id: string
  label: string
  cls: VehicleClass
  route_id: string
  driver: { name: string; lang: Lang }
  tank_l?: number
  permit_gvw_kg?: number
  cargo?: { desc: string; value_inr: number }
  cruise_kmh: number
  /** start position along the route (0–1) and direction */
  s0: number
  dir: 1 | -1
}

const CARGO = [
  ['Cement, 40 bags/t', 420000], ['Steel coils', 1850000], ['Packaged FMCG', 2400000], ['Auto components', 3100000],
  ['Tomatoes, 24 t', 360000], ['Pharma, temperature-controlled', 5200000], ['Textiles', 1600000], ['Electronics', 6800000],
] as const

export function buildRoster(routes: RouteGeo[], seed = 2026): RosterVehicle[] {
  const r = rng(seed)
  const pick = <T,>(arr: readonly T[]) => arr[Math.floor(r() * arr.length)]
  const plate = (rto: string) =>
    `${rto}-${LETTERS[Math.floor(r() * LETTERS.length)]}${LETTERS[Math.floor(r() * LETTERS.length)]}-${String(1000 + Math.floor(r() * 9000))}`
  const out: RosterVehicle[] = []
  const used = new Set<string>()
  const uniquePlate = (rto: string) => {
    let p = plate(rto)
    while (used.has(p)) p = plate(rto)
    used.add(p)
    return p
  }
  for (const route of routes) {
    const n = route.kind === 'corridor' ? 20 : 14
    for (let i = 0; i < n; i++) {
      const isEv = route.kind === 'city'
      const label = uniquePlate(pick(isEv ? EV_RTO : HCV_RTO))
      const [name, lang] = pick(DRIVERS)
      const cls: VehicleClass = isEv ? (r() < 0.55 ? 'EV3W' : 'ELCV') : 'HCV'
      const cargo = pick(CARGO)
      out.push({
        vehicle_id: label.replace(/-/g, ''),
        label,
        cls,
        route_id: route.id,
        driver: { name, lang },
        tank_l: isEv ? undefined : pick([300, 350, 400]),
        permit_gvw_kg: isEv ? undefined : pick([35000, 42000, 49000]),
        cargo: isEv ? undefined : { desc: cargo[0], value_inr: cargo[1] },
        cruise_kmh: isEv ? 16 + r() * 14 : 46 + r() * 22,
        s0: r(),
        dir: r() < 0.5 ? 1 : -1,
      })
    }
  }
  return out
}
