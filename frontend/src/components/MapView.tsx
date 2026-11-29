import { useEffect, useRef, useState } from 'react'
import { Map as MlMap, setWorkerUrl, type GeoJSONFeature, type MapLayerMouseEvent, type StyleSpecification } from 'maplibre-gl'
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url'
import { isActive, useStore } from '../store'
import type { Incident, VehicleState } from '../data/contract'
import { circle, Path, type GeoFixture } from '../lib/geo'
import { markerCoordinates, updateMarker, type VehicleMarker } from '../lib/vehicleMotion'

setWorkerUrl(workerUrl)

const STYLE_URL = 'https://tiles.openfreemap.org/styles/dark'
const ROUTE_ONLY_STYLE: StyleSpecification = {
  version: 8,
  sources: {},
  layers: [{ id: 'background', type: 'background', paint: { 'background-color': '#070b13' } }],
}
const SEV_COLOR = { critical: '#ff4f64', high: '#ff8b3d', medium: '#f2c544', low: '#6f8cb6' }
const ZONE_COLOR: Record<string, string> = {
  hotspot: '#ff8b3d', depot: '#8fb0ff', pump: '#9085e9', rough: '#f2c544', customer: '#c9d4e8', hospital: '#ff4f64', service: '#5fd3f5',
}

type Setter = { setData(d: unknown): void }

/** Re-tint the OpenFreeMap dark style toward the console's blue-black palette. */
async function loadStyle(): Promise<StyleSpecification> {
  const response = await fetch(STYLE_URL, { signal: AbortSignal.timeout(5000) })
  if (!response.ok) throw new Error(`Basemap returned HTTP ${response.status}`)
  const style = await response.json() as StyleSpecification
  const tint: Record<string, Record<string, unknown>> = {
    background: { 'background-color': '#070b13' },
    water: { 'fill-color': '#0c1a2c' },
    waterway: { 'line-color': '#0c1a2c' },
    landuse_residential: { 'fill-color': '#0b111c', 'fill-opacity': 0.6 },
    landcover_wood: { 'fill-color': '#0a1219' },
    landuse_park: { 'fill-color': '#0a1219' },
    building: { 'fill-color': '#0b1019', 'fill-outline-color': '#111a28' },
    highway_minor: { 'line-color': '#111927' },
    highway_major_inner: { 'line-color': '#1a2436' },
    highway_major_casing: { 'line-color': 'rgba(70,90,125,0.35)' },
    highway_major_subtle: { 'line-color': '#1d283c' },
    highway_motorway_inner: { 'line-color': '#25324a' },
    highway_motorway_casing: { 'line-color': 'rgba(90,112,150,0.4)' },
    highway_motorway_subtle: { 'line-color': '#1f2b40' },
    boundary_state: { 'line-color': '#2a3550' },
  }
  for (const layer of style.layers) {
    const p = tint[layer.id]
    if (p && 'paint' in layer) layer.paint = { ...(layer.paint ?? {}), ...p } as never
    if (layer.type === 'symbol' && layer.id.startsWith('place_')) {
      layer.paint = { ...(layer.paint ?? {}), 'text-color': '#6d7a93', 'text-halo-color': 'rgba(7,11,19,0.85)' } as never
    }
  }
  return style
}

function vehicleFC(list: VehicleState[], incidents: Record<string, Incident>, visible?: Set<string>) {
  return {
    type: 'FeatureCollection',
    features: list.map((v) => {
      let sev = ''
      for (const id of v.open_incidents) {
        const inc = incidents[id]
        if (inc && isActive(inc) && (!visible || visible.has(id))) {
          if (!sev || ['critical', 'high', 'medium', 'low'].indexOf(inc.severity) < ['critical', 'high', 'medium', 'low'].indexOf(sev)) sev = inc.severity
        }
      }
      return {
        type: 'Feature',
        geometry: { type: 'Point', coordinates: [v.lon, v.lat] },
        properties: { id: v.vehicle_id, ev: v.cls !== 'HCV' ? 1 : 0, stopped: v.speed_kmh < 1 ? 1 : 0, sev, heading: v.heading },
      }
    }),
  }
}

export function MapView({ geo, visibleIncidentIds }: { geo: GeoFixture; visibleIncidentIds?: Set<string> }) {
  const el = useRef<HTMLDivElement>(null)
  const mapRef = useRef<MlMap | null>(null)
  const [ready, setReady] = useState(false)
  const [routeOnly, setRouteOnly] = useState(false)
  const [layers, setLayers] = useState({ zones: true, routes: true })
  const visible = useRef(visibleIncidentIds)

  useEffect(() => {
    let disposed = false
    loadStyle().catch(() => ROUTE_ONLY_STYLE).then((style) => {
      if (disposed || !el.current) return
      setRouteOnly(style === ROUTE_ONLY_STYLE)
      const map = new MlMap({
        container: el.current,
        style,
        center: [77.45, 12.98],
        zoom: 8.9,
        minZoom: 6,
        maxZoom: 16,
        attributionControl: { compact: true },
        fadeDuration: 0,
      })
      mapRef.current = map
      // The basemap references a few sprite icons we do not use; register blanks so the console stays clean.
      map.setMissingStyleImageResolver((id) => {
        if (!map.hasImage(id)) map.addImage(id, { width: 1, height: 1, data: new Uint8Array(4) })
      })
      map.on('load', () => {
        map.addSource('routes', {
          type: 'geojson',
          data: { type: 'FeatureCollection', features: geo.routes.map((r) => ({ type: 'Feature', properties: { kind: r.kind, road: r.road }, geometry: { type: 'LineString', coordinates: r.coords } })) },
        })
        map.addLayer({ id: 'routes', type: 'line', source: 'routes', paint: { 'line-color': ['match', ['get', 'kind'], 'city', '#2a6f86', '#3a5288'], 'line-width': ['interpolate', ['linear'], ['zoom'], 8, 1.4, 13, 3.5], 'line-opacity': 0.75 } })
        map.addSource('zones', {
          type: 'geojson',
          data: { type: 'FeatureCollection', features: geo.zones.map((z) => ({ type: 'Feature', properties: { kind: z.kind, name: z.name, color: ZONE_COLOR[z.kind] }, geometry: { type: 'Polygon', coordinates: [circle(z.center, z.radius_m)] } })) },
        })
        map.addLayer({ id: 'zones-fill', type: 'fill', source: 'zones', paint: { 'fill-color': ['get', 'color'], 'fill-opacity': 0.1 } })
        map.addLayer({ id: 'zones-line', type: 'line', source: 'zones', paint: { 'line-color': ['get', 'color'], 'line-width': 1.2, 'line-opacity': 0.7, 'line-dasharray': [2, 1.5] } })
        if (style.glyphs) map.addLayer({ id: 'zones-label', type: 'symbol', source: 'zones', minzoom: 10.5, layout: { 'text-field': ['get', 'name'], 'text-size': 11, 'text-font': ['Noto Sans Regular'], 'text-offset': [0, 1.2] }, paint: { 'text-color': ['get', 'color'], 'text-halo-color': '#070b13', 'text-halo-width': 1.4 } })

        map.addSource('track', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
        map.addLayer({ id: 'track-line', type: 'line', source: 'track', layout: { 'line-cap': 'round', 'line-join': 'round' }, paint: { 'line-color': '#8fb0ff', 'line-width': ['interpolate', ['linear'], ['zoom'], 8, 2, 14, 4], 'line-opacity': 0.9 } })
        map.addSource('track-cursor', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
        map.addLayer({ id: 'track-cursor', type: 'circle', source: 'track-cursor', paint: { 'circle-radius': 8, 'circle-color': '#ffc21a', 'circle-stroke-color': '#070b13', 'circle-stroke-width': 2 } })

        map.addSource('incidents', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
        map.addLayer({ id: 'inc-halo', type: 'circle', source: 'incidents', paint: { 'circle-radius': 16, 'circle-color': ['get', 'color'], 'circle-opacity': 0.12, 'circle-stroke-color': ['get', 'color'], 'circle-stroke-width': 1.5, 'circle-stroke-opacity': 0.8 } })

        map.addSource('vehicles', { type: 'geojson', data: { type: 'FeatureCollection', features: [] } })
        map.addLayer({
          id: 'veh', type: 'circle', source: 'vehicles',
          paint: {
            'circle-radius': ['interpolate', ['linear'], ['zoom'], 8, ['case', ['!=', ['get', 'sev'], ''], 5.5, 3], 13, ['case', ['!=', ['get', 'sev'], ''], 9, 6]],
            'circle-color': ['match', ['get', 'sev'], 'critical', SEV_COLOR.critical, 'high', SEV_COLOR.high, 'medium', SEV_COLOR.medium, 'low', SEV_COLOR.low, ['case', ['==', ['get', 'ev'], 1], '#199e70', '#3987e5']],
            'circle-opacity': ['case', ['==', ['get', 'stopped'], 1], 0.55, 0.95],
            'circle-stroke-color': '#070b13',
            'circle-stroke-width': 1,
          },
        })
        map.addLayer({
          id: 'veh-sel', type: 'circle', source: 'vehicles', filter: ['==', ['get', 'id'], ''],
          paint: { 'circle-radius': 13, 'circle-color': 'rgba(0,0,0,0)', 'circle-stroke-color': '#8fb0ff', 'circle-stroke-width': 2 },
        })
        const click = (e: MapLayerMouseEvent) => {
          const f = e.features?.[0] as GeoJSONFeature | undefined
          if (f) useStore.getState().selectVehicle(String(f.properties.id))
        }
        map.on('click', 'veh', click)
        map.on('mouseenter', 'veh', () => (map.getCanvas().style.cursor = 'pointer'))
        map.on('mouseleave', 'veh', () => (map.getCanvas().style.cursor = ''))
        map.on('click', 'inc-halo', (e) => {
          const f = e.features?.[0]
          if (f) useStore.getState().selectIncident(String(f.properties.id))
        })
        setReady(true)
      })
    })
    return () => {
      disposed = true
      mapRef.current?.remove()
      mapRef.current = null
    }
  }, [geo])

  // Only animate consecutive positions along a known route.
  useEffect(() => {
    if (!ready) return
    const map = mapRef.current!
    const paths = new Map(geo.routes.map((route) => [route.id, new Path(route.coords)]))
    let markers = new Map<string, VehicleMarker>()
    let raf = 0
    let last = 0
    const receive = (s: ReturnType<typeof useStore.getState>) => {
      const at = performance.now()
      const serverWall = Date.now() + s.serverClockOffset
      const next = new Map<string, VehicleMarker>()
      for (const vehicle of s.vehicleList) {
        next.set(vehicle.vehicle_id, updateMarker(markers.get(vehicle.vehicle_id), vehicle, paths.get(vehicle.route_id), at, serverWall))
      }
      markers = next
    }
    const apply = (at: number) => {
      const { vehicleList, incidents } = useStore.getState()
      const fc = vehicleFC(vehicleList, incidents, visible.current)
      for (const f of fc.features) {
        const marker = markers.get(f.properties.id)
        if (marker) f.geometry.coordinates = markerCoordinates(marker, at)
      }
      ;(map.getSource('vehicles') as unknown as Setter).setData(fc)
    }
    const unsub = useStore.subscribe((s, p) => {
      if (s.vehicleList !== p.vehicleList) receive(s)
      if (s.incidents !== p.incidents) {
        const feats = Object.values(s.incidents).filter(isActive).map((i) => ({
          type: 'Feature', geometry: { type: 'Point', coordinates: [i.location.lon, i.location.lat] }, properties: { id: i.id, color: SEV_COLOR[i.severity] },
        }))
        ;(map.getSource('incidents') as unknown as Setter).setData({ type: 'FeatureCollection', features: feats })
      }
    })
    const loop = (t: number) => {
      if (t - last > 66) {
        apply(t)
        const r = 14 + 6 * (0.5 + 0.5 * Math.sin(t / 380))
        map.setPaintProperty('inc-halo', 'circle-radius', r)
        last = t
      }
      raf = requestAnimationFrame(loop)
    }
    raf = requestAnimationFrame(loop)
    // Paint current incidents immediately.
    const s = useStore.getState()
    receive(s)
    ;(map.getSource('incidents') as unknown as Setter).setData({
      type: 'FeatureCollection',
      features: Object.values(s.incidents).filter(isActive).map((i) => ({ type: 'Feature', geometry: { type: 'Point', coordinates: [i.location.lon, i.location.lat] }, properties: { id: i.id, color: SEV_COLOR[i.severity] } })),
    })
    return () => {
      cancelAnimationFrame(raf)
      unsub()
    }
  }, [geo.routes, ready])

  useEffect(() => {
    visible.current = visibleIncidentIds
    if (!ready) return
    mapRef.current!.setFilter('inc-halo', visibleIncidentIds ? ['in', ['get', 'id'], ['literal', [...visibleIncidentIds]]] : null)
  }, [ready, visibleIncidentIds])

  const focus = useStore((s) => s.focus)
  useEffect(() => {
    if (ready && focus) mapRef.current?.flyTo({ center: [focus.lon, focus.lat], zoom: focus.zoom ?? 12, speed: 1.6, curve: 1.3 })
  }, [focus, ready])

  const track = useStore((s) => s.track)
  const replayIndex = useStore((s) => s.replayIndex)
  useEffect(() => {
    if (!ready) return
    const data = track ? { type: 'Feature', geometry: { type: 'LineString', coordinates: track.coords }, properties: {} } : { type: 'FeatureCollection', features: [] }
    ;(mapRef.current!.getSource('track') as unknown as Setter).setData(data)
  }, [track, ready])
  useEffect(() => {
    if (!ready) return
    const point = track?.points[replayIndex]
    const data = point ? { type: 'Feature', geometry: { type: 'Point', coordinates: [point[2], point[1]] }, properties: {} } : { type: 'FeatureCollection', features: [] }
    ;(mapRef.current!.getSource('track-cursor') as unknown as Setter).setData(data)
  }, [track, replayIndex, ready])

  const selected = useStore((s) => s.selectedVehicle)
  useEffect(() => {
    if (ready) mapRef.current?.setFilter('veh-sel', ['==', ['get', 'id'], selected ?? ''])
  }, [selected, ready])

  useEffect(() => {
    if (!ready) return
    const m = mapRef.current!
    for (const id of ['zones-fill', 'zones-line', 'zones-label']) {
      if (m.getLayer(id)) m.setLayoutProperty(id, 'visibility', layers.zones ? 'visible' : 'none')
    }
    m.setLayoutProperty('routes', 'visibility', layers.routes ? 'visible' : 'none')
  }, [layers, ready])

  return (
    <>
      <div ref={el} className="map" />
      <div className="map-overlay map-legend" aria-label="Map legend">
        {routeOnly && <div className="lg muted">Fleet routes · base map unavailable</div>}
        <div className="lg"><i style={{ background: 'var(--hcv)' }} />Diesel truck</div>
        <div className="lg"><i style={{ background: 'var(--ev)' }} />EV last-mile</div>
        <div className="lg"><i style={{ background: 'var(--high)', boxShadow: '0 0 0 3px rgba(255,139,61,0.25)' }} />Open incident</div>
        <div className="lg"><i className="sq" style={{ border: '1.5px dashed var(--high)' }} />Theft hotspot</div>
        <div className="lg"><i className="sq" style={{ border: '1.5px dashed #9085e9' }} />Approved pump</div>
        {track && <div className="lg"><i className="ln" style={{ background: '#8fb0ff' }} />Track replayed from Kafka</div>}
      </div>
      <div className="map-overlay map-tools">
        <div className="seg" role="group" aria-label="Map layers">
          <button className={layers.routes ? 'on' : ''} onClick={() => setLayers((l) => ({ ...l, routes: !l.routes }))}>Routes</button>
          <button className={layers.zones ? 'on' : ''} onClick={() => setLayers((l) => ({ ...l, zones: !l.zones }))}>Geofences</button>
        </div>
        <div className="seg">
          <button onClick={() => mapRef.current?.flyTo({ center: [77.45, 12.98], zoom: 8.9 })}>Region</button>
          <button onClick={() => mapRef.current?.flyTo({ center: [77.62, 12.96], zoom: 11.3 })}>City</button>
        </div>
      </div>
    </>
  )
}
