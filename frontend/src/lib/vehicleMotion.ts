import type { VehicleState } from '../data/contract'
import type { LonLat, Path } from './geo'

type RoutePosition = { path: Path; distance: number }

export interface VehicleMarker {
  sample: VehicleState
  point: LonLat
  route?: RoutePosition
  receivedAt: number
  motion?: { from: number; duration: number }
}

const MAX_FRAME_GAP_MS = 2500
const FRESH_POSITION_MS = 12_000

function distanceAt(marker: VehicleMarker, end: number, at: number) {
  if (!marker.motion) return end
  const { from, duration } = marker.motion
  const progress = Math.max(0, Math.min(1, (at - marker.receivedAt) / duration))
  return from + (end - from) * progress
}

export function markerCoordinates(marker: VehicleMarker, at: number): LonLat {
  return marker.route && marker.motion ? marker.route.path.at(distanceAt(marker, marker.route.distance, at)).p : marker.point
}

export function updateMarker(previous: VehicleMarker | undefined, vehicle: VehicleState, path: Path | undefined, at: number, serverWall: number): VehicleMarker {
  const distance = vehicle.route_progress_m
  const route = path && typeof distance === 'number' && distance >= 0 && distance <= path.length + 1
    ? { path, distance } : undefined
  const marker: VehicleMarker = { sample: vehicle, point: route ? route.path.at(route.distance).p : [vehicle.lon, vehicle.lat], route, receivedAt: at }
  if (!previous) return marker

  const old = previous.sample
  if (old.ts === vehicle.ts && old.source_wall === vehicle.source_wall) return previous
  if (vehicle.source_wall !== undefined && serverWall - vehicle.source_wall > FRESH_POSITION_MS) return previous

  // Resume from the new sample after an interruption, a routing change, or a discontinuity.
  const arrivalGap = at - previous.receivedAt
  const sourceGap = old.source_wall !== undefined && vehicle.source_wall !== undefined
    ? vehicle.source_wall - old.source_wall : arrivalGap
  const eventGap = vehicle.ts - old.ts
  if (!route || previous.route?.path !== route.path || eventGap <= 0 || sourceGap <= 0 ||
      sourceGap > MAX_FRAME_GAP_MS || arrivalGap > MAX_FRAME_GAP_MS || arrivalGap < sourceGap / 2) return marker

  const travelBudget = Math.max(old.speed_kmh, vehicle.speed_kmh) * eventGap / 3600 + 40
  if (Math.abs(route.distance - previous.route.distance) > travelBudget) return marker

  const from = distanceAt(previous, previous.route.distance, at)
  if (from !== route.distance) marker.motion = { from, duration: Math.max(700, Math.min(1200, sourceGap)) }
  return marker
}
