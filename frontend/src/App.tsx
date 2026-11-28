import { useEffect, useState } from 'react'
import { useStore, VIEWS, type View } from './store'
import type { GeoFixture } from './lib/geo'
import { FixtureSource } from './data/fixture/FixtureSource'
import { LiveSource } from './data/source'
import { Rail, TopBar } from './components/Shell'
import { CommandView } from './components/CommandView'
import { IncidentDrawer } from './components/IncidentDrawer'
import { PipelineView } from './components/PipelineView'
import { FleetView } from './components/FleetView'
import { ScenarioLab } from './components/ScenarioLab'

function pickSource(geo: GeoFixture, consoleBase: URL) {
  const qs = new URLSearchParams(location.search)
  const source = qs.get('source')
  const gateway = qs.get('gateway') ?? import.meta.env.VITE_GATEWAY_URL
  if (source !== 'fixture' && (source === 'live' || gateway || import.meta.env.VITE_DEFAULT_SOURCE === 'live')) {
    const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(location.hostname)
    const localPreview = loopback && location.port === '4173'
    const defaultGateway = import.meta.env.DEV || localPreview ? 'http://localhost:8080' : consoleBase
    return new LiveSource(gateway || defaultGateway)
  }
  return new FixtureSource(geo)
}

export default function App() {
  const [geo, setGeo] = useState<GeoFixture | null>(null)
  const [error, setError] = useState<string | null>(null)
  const view = useStore((s) => s.view)

  useEffect(() => {
    const timer = window.setInterval(() => useStore.setState({ wallNow: Date.now() }), 500)
    return () => window.clearInterval(timer)
  }, [])

  useEffect(() => {
    let cancelled = false
    const consoleBase = new URL(import.meta.env.BASE_URL, document.baseURI)
    fetch(new URL('fixtures/geo.json', consoleBase))
      .then((r) => {
        if (!r.ok) throw new Error(`geo.json returned ${r.status}`)
        return r.json() as Promise<GeoFixture>
      })
      .then((g) => {
        if (cancelled) return
        setGeo(g)
        useStore.getState().connect(pickSource(g, consoleBase))
      })
      .catch((e: Error) => !cancelled && setError(e.message))
    return () => {
      cancelled = true
      useStore.getState().source?.stop()
    }
  }, [])

  // Hash routing so each view can be bookmarked. The store reads the initial hash itself.
  useEffect(() => {
    const fromHash = () => {
      const h = location.hash.slice(1) as View
      if (VIEWS.includes(h)) useStore.getState().setView(h)
    }
    window.addEventListener('hashchange', fromHash)
    return () => window.removeEventListener('hashchange', fromHash)
  }, [])
  useEffect(() => {
    if (location.hash.slice(1) !== view) history.replaceState(null, '', `#${view}`)
  }, [view])

  if (error) return <div className="empty" style={{ height: '100%' }}>Could not load road geometry ({error}). Check that public/fixtures/geo.json exists.</div>
  if (!geo) return <div className="empty" style={{ height: '100%' }}>Loading PRAHARI…</div>

  return (
    <div className="app">
      <Rail />
      <TopBar />
      <main className="main">
        {view === 'command' && <CommandView geo={geo} />}
        {view === 'pipeline' && <PipelineView />}
        {view === 'fleet' && <FleetView geo={geo} />}
        {view === 'lab' && <ScenarioLab />}
        <IncidentDrawer />
      </main>
    </div>
  )
}
