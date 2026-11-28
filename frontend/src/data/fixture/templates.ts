// Pre-written incident records for the fixture player. These are hand-authored
// examples that follow incident.v1. They contain no detection logic: belief values,
// evidence and series are scripted so the console can be designed before the
// Condense pipeline exists.
import type { Evidence, Incident, Lang, Nudge, Playbook, Severity, Suppression } from '../contract'
import { TRACE } from '../pipeline'
import type { RosterVehicle } from './fleet'

export interface Ctx {
  v: RosterVehicle
  now: number
  lat: number
  lon: number
  place: string
  r: () => number
  seq: number
}

const DIESEL_INR = 89
const jit = (r: () => number, base: number, spread: number) => base + (r() - 0.5) * 2 * spread
const round1 = (x: number) => Math.round(x * 10) / 10
const r2 = (x: number) => Math.round(x * 100) / 100

function lineage(playbook: Playbook, start: number, r: () => number): { ln: [string, number][]; latency: number } {
  const path = TRACE[playbook]
  let t = start
  const ln: [string, number][] = [['sim', t]]
  for (const stage of path.slice(1)) {
    t += Math.round(stage === 'fusion-engine' ? jit(r, 140, 60) : stage.startsWith('http') || stage.startsWith('mqtt') ? jit(r, 90, 40) : jit(r, 35, 20))
    ln.push([stage, t])
  }
  return { ln, latency: t - start }
}

function series(n: number, stepMs: number, end: number, fns: Record<string, (i: number, n: number) => number>) {
  const t: number[] = []
  const out: Record<string, number[]> = {}
  for (const k of Object.keys(fns)) out[k] = []
  for (let i = 0; i < n; i++) {
    t.push(end - (n - 1 - i) * stepMs)
    for (const [k, f] of Object.entries(fns)) out[k].push(r2(f(i, n)))
  }
  return { t, ...out }
}

function ev(type: string, label: string, mass: number, alpha: number, ts: number, source: string): Evidence {
  return { type, label, mass: r2(mass), alpha: r2(alpha), ts, source }
}

interface Built {
  incident: Incident
  nudge?: Nudge
}

function base(
  ctx: Ctx,
  playbook: Playbook,
  severity: Severity,
  extra: Pick<Incident, 'title' | 'belief' | 'plausibility' | 'evidence' | 'vetoes' | 'action' | 'narrative' | 'series' | 'baseline' | 'impact_inr' | 'impact_basis'> & { life_safety?: boolean; openedAgoMs?: number },
): Incident {
  const { ln, latency } = lineage(playbook, ctx.now - 900, ctx.r)
  return {
    schema: 'incident.v1',
    id: `inc_${playbook.toLowerCase().slice(0, 4)}_${ctx.v.vehicle_id.slice(-4)}_${ctx.seq}`,
    rev: 1,
    vehicle_id: ctx.v.vehicle_id,
    vehicle_label: ctx.v.label,
    playbook,
    status: severity === 'critical' ? 'ESCALATED' : 'OPEN',
    severity,
    life_safety: extra.life_safety ?? false,
    conflict: r2(ctx.r() * 0.06),
    opened_at: ctx.now - (extra.openedAgoMs ?? 0),
    updated_at: ctx.now,
    location: { lat: ctx.lat, lon: ctx.lon, place: ctx.place },
    latency_ms: latency,
    _ln: ln,
    title: extra.title,
    belief: r2(extra.belief),
    plausibility: r2(Math.min(0.999, extra.plausibility)),
    evidence: extra.evidence,
    vetoes: extra.vetoes,
    action: extra.action,
    narrative: extra.narrative,
    series: extra.series,
    baseline: extra.baseline,
    impact_inr: Math.round(extra.impact_inr),
    impact_basis: extra.impact_basis,
  }
}

type Builder = (ctx: Ctx) => Built

export const BUILDERS: Record<Playbook, Builder> = {
  FUEL_THEFT(ctx) {
    const { v, now, r, place } = ctx
    const L = round1(jit(r, 36, 6))
    const dwell = Math.round(jit(r, 15, 3))
    const fuel0 = jit(r, 240, 40)
    const s = series(60, 45000, now, {
      speed_kmh: (i) => (i < 22 || i > 22 + dwell * 1.33 ? Math.max(0, jit(r, 54, 6)) : 0),
      fuel_l: (i) => {
        const burn = i * 0.22
        const stopStart = 24
        const drop = i < stopStart ? 0 : i > stopStart + 10 ? L : (L * (i - stopStart)) / 10
        return fuel0 - burn - drop + jit(r, 0, 0.6)
      },
      ign: (i) => (i >= 22 && i <= 22 + dwell * 1.33 ? 0 : 1),
    })
    const bel = jit(r, 0.93, 0.03)
    return {
      incident: base(ctx, 'FUEL_THEFT', 'high', {
        title: 'Fuel siphoning at an unscheduled stop',
        belief: bel,
        plausibility: bel + 0.04,
        evidence: [
          ev('fuel.drop_unexplained', `Fuel fell ${L} L with the engine off`, 0.52, 0.84, now - 6 * 60000, 'fuel-forensics'),
          ev('trip.unscheduled_stop', `Unscheduled stop, ${dwell} min`, 0.24, 0.86, now - dwell * 60000, 'trip-state'),
          ev('zone.hotspot', `Inside hotspot: ${place}`, 0.29, 0.78, now - dwell * 60000, 'geofence'),
          ev('trip.ignition_off_dwell', 'Ignition off for the whole stop', 0.18, 0.9, now - (dwell - 1) * 60000, 'trip-state'),
        ],
        vetoes: [
          { type: 'fuel.card_match', label: 'No fuel-card transaction within ±15 min', applied: false },
          { type: 'fuel.slosh_likely', label: 'Vehicle stationary, slosh ruled out', applied: false },
        ],
        action: { code: 'CALL_DRIVER', label: 'Call the driver, hold the truck at the next checkpoint and request CCTV from the dhaba.' },
        narrative: {
          en: `${v.label} stopped ${dwell} min at ${place} with the engine off. Fuel fell ${L} L and no fuel-card transaction covers it.`,
          hi: `${v.label} ${place} पर ${dwell} मिनट इंजन बंद करके रुका। ईंधन ${L} लीटर घटा और कोई फ्यूल-कार्ड लेनदेन नहीं मिला।`,
          kn: `${v.label} ${place} ಬಳಿ ಎಂಜಿನ್ ಆಫ್ ಮಾಡಿ ${dwell} ನಿಮಿಷ ನಿಂತಿತ್ತು. ಇಂಧನ ${L} ಲೀಟರ್ ಕಡಿಮೆಯಾಗಿದೆ, ಯಾವುದೇ ಫ್ಯೂಯಲ್ ಕಾರ್ಡ್ ವಹಿವಾಟು ಇಲ್ಲ.`,
        },
        series: s,
        baseline: { fired: true, rule: 'fuel_drop > 20 L in 300 s' },
        impact_inr: L * DIESEL_INR,
        impact_basis: `${L} L × ₹${DIESEL_INR}/L`,
      }),
    }
  },

  MICRO_SIPHON(ctx) {
    const { v, now, r } = ctx
    const drops = [round1(jit(r, 12, 1.5)), round1(jit(r, 11.5, 1.5)), round1(jit(r, 12.5, 1.5))]
    const total = round1(drops.reduce((a, b) => a + b, 0))
    const fuel0 = jit(r, 330, 20)
    const stops = [14, 34, 52]
    const s = series(64, 300000, now, {
      speed_kmh: (i) => (stops.some((st) => i >= st && i < st + 3) ? 0 : Math.max(0, jit(r, 52, 8))),
      fuel_l: (i) => {
        let f = fuel0 - i * 1.6
        stops.forEach((st, k) => {
          if (i >= st + 2) f -= drops[k]
          else if (i >= st) f -= (drops[k] * (i - st + 1)) / 3
        })
        return f + jit(r, 0, 0.7)
      },
    })
    const bel = jit(r, 0.87, 0.03)
    return {
      incident: base(ctx, 'MICRO_SIPHON', 'high', {
        title: 'Repeated small fuel losses across stops',
        belief: bel,
        plausibility: bel + 0.07,
        openedAgoMs: 4 * 60000,
        evidence: [
          ev('fuel.cumulative_loss', `${total} L lost over 3 stops in 5 h`, 0.58, 0.81, now - 3 * 60000, 'fuel-forensics'),
          ev('fuel.drop_unexplained', `Drops of ${drops.join(' L, ')} L, each under the 20 L alert`, 0.21, 0.84, now - 15 * 60000, 'fuel-forensics'),
          ev('trip.unscheduled_stop', '3 unscheduled stops', 0.3, 0.86, now - 70 * 60000, 'trip-state'),
          ev('zone.hotspot', '2 of 3 stops inside hotspots', 0.2, 0.78, now - 70 * 60000, 'geofence'),
        ],
        vetoes: [{ type: 'fuel.card_match', label: 'No card transactions during the trip', applied: false }],
        action: { code: 'AUDIT_STOPS', label: 'Review the three stops with the driver and book a tank-seal inspection at the destination.' },
        narrative: {
          en: `${v.label} lost ${total} L across 3 stops in 5 h. Each drop was under the 20 L sensor alert, so no single alarm fired.`,
          hi: `${v.label} ने 5 घंटे में 3 पड़ावों पर कुल ${total} लीटर ईंधन खोया। हर गिरावट 20 लीटर से कम थी, इसलिए कोई अलर्ट नहीं बजा।`,
          kn: `${v.label} 5 ಗಂಟೆಗಳಲ್ಲಿ 3 ನಿಲುಗಡೆಗಳಲ್ಲಿ ಒಟ್ಟು ${total} ಲೀಟರ್ ಇಂಧನ ಕಳೆದುಕೊಂಡಿದೆ. ಪ್ರತಿ ಇಳಿಕೆ 20 ಲೀಟರ್‌ಗಿಂತ ಕಡಿಮೆ ಇದ್ದುದರಿಂದ ಯಾವುದೇ ಎಚ್ಚರಿಕೆ ಬಂದಿಲ್ಲ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'fuel_drop > 20 L in 300 s' },
        impact_inr: total * DIESEL_INR,
        impact_basis: `${total} L × ₹${DIESEL_INR}/L`,
      }),
    }
  },

  SHORT_FILL(ctx) {
    const { now, r, place } = ctx
    const card = 200
    const sensor = Math.round(jit(r, 168, 4))
    const diff = card - sensor
    const fuel0 = jit(r, 90, 15)
    const s = series(40, 30000, now, {
      speed_kmh: (i) => (i >= 12 && i < 30 ? 0 : Math.max(0, jit(r, 30, 10))),
      fuel_l: (i) => (i < 16 ? fuel0 : i < 26 ? fuel0 + (sensor * (i - 16)) / 10 : fuel0 + sensor) + jit(r, 0, 0.8),
      card_l: (i) => (i < 26 ? fuel0 : fuel0 + card),
    })
    return {
      incident: base(ctx, 'SHORT_FILL', 'medium', {
        title: 'Pump billed more fuel than the tank received',
        belief: jit(r, 0.9, 0.02),
        plausibility: 0.95,
        evidence: [
          ev('fuel.short_fill', `Card ${card} L vs tank +${sensor} L (−${Math.round((diff / card) * 100)}%)`, 0.8, 0.88, now - 60000, 'merge → fusion'),
          ev('fuel.refuel', `Refuel episode measured: +${sensor} L`, 0.15, 0.92, now - 5 * 60000, 'fuel-forensics'),
        ],
        vetoes: [{ type: 'fuel.sensor_fault', label: 'Sensor calibrated 12 days ago, residuals normal', applied: false }],
        action: { code: 'DISPUTE_PUMP', label: 'Dispute with the pump now, while the truck is still on site. Flag this pump for the fuel-card program.' },
        narrative: {
          en: `Fuel card billed ${card} L at ${place}, but the tank received ${sensor} L: ${diff} L short.`,
          hi: `${place} पर फ्यूल कार्ड से ${card} लीटर का बिल बना, पर टैंक में केवल ${sensor} लीटर पहुँचा। ${diff} लीटर कम।`,
          kn: `${place} ನಲ್ಲಿ ಫ್ಯೂಯಲ್ ಕಾರ್ಡ್‌ನಲ್ಲಿ ${card} ಲೀಟರ್ ಬಿಲ್ ಆಗಿದೆ, ಆದರೆ ಟ್ಯಾಂಕ್‌ಗೆ ${sensor} ಲೀಟರ್ ಮಾತ್ರ ಬಂದಿದೆ. ${diff} ಲೀಟರ್ ಕಡಿಮೆ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'no card data in baseline' },
        impact_inr: diff * DIESEL_INR,
        impact_basis: `${diff} L × ₹${DIESEL_INR}/L`,
      }),
    }
  },

  CARGO_TAMPER(ctx) {
    const { v, now, r, place } = ctx
    const km = round1(jit(r, 3.2, 0.6))
    const dwell = Math.round(jit(r, 22, 4))
    const t = round1(jit(r, 1.4, 0.3))
    const load0 = jit(r, 31, 3)
    const s = series(50, 60000, now, {
      speed_kmh: (i) => (i >= 24 && i < 24 + dwell ? 0 : Math.max(0, jit(r, 44, 8))),
      load_t: (i) => (i < 30 ? load0 : i < 36 ? load0 - (t * (i - 30)) / 6 : load0 - t) + jit(r, 0, 0.05),
      deviation_km: (i) => (i < 16 ? jit(r, 0.1, 0.08) : i < 24 ? (km * (i - 16)) / 8 : i < 24 + dwell ? km : Math.max(0, km - (i - 24 - dwell) * 0.6)),
    })
    const value = v.cargo?.value_inr ?? 1800000
    const bel = jit(r, 0.86, 0.04)
    return {
      incident: base(ctx, 'CARGO_TAMPER', 'high', {
        title: 'Load removed during an off-route stop',
        belief: bel,
        plausibility: bel + 0.08,
        evidence: [
          ev('load.drop_unscheduled', `Axle load fell ${t} t while stopped`, 0.6, 0.8, now - 12 * 60000, 'load-watch'),
          ev('trip.route_deviation', `${km} km off the planned route`, 0.35, 0.82, now - 30 * 60000, 'trip-state'),
          ev('event.door', 'Rear door opened for 9 min', 0.3, 0.88, now - 16 * 60000, 'normalizer'),
          ev('trip.unscheduled_stop', `Unscheduled stop, ${dwell} min`, 0.2, 0.86, now - dwell * 60000, 'trip-state'),
        ],
        vetoes: [{ type: 'zone.customer', label: 'Stop is not inside any customer or drop geofence', applied: false }],
        action: { code: 'CALL_CONSIGNEE', label: 'Call the driver and the consignee, send the nearest patrol partner and do a seal check on delivery.' },
        narrative: {
          en: `${v.label} left its planned route by ${km} km and stopped ${dwell} min near ${place}, outside any customer site. Axle load fell ${t} t and the rear door opened.`,
          hi: `${v.label} तय रास्ते से ${km} किमी हटकर ${place} के पास ${dwell} मिनट रुका। एक्सल लोड ${t} टन घटा और पिछला दरवाज़ा खुला।`,
          kn: `${v.label} ನಿಗದಿತ ಮಾರ್ಗದಿಂದ ${km} ಕಿ.ಮೀ. ಬೇರೆಡೆಗೆ ಹೋಗಿ ${place} ಬಳಿ ${dwell} ನಿಮಿಷ ನಿಂತಿತ್ತು. ಆಕ್ಸಲ್ ಲೋಡ್ ${t} ಟನ್ ಕಡಿಮೆಯಾಗಿದೆ, ಹಿಂಬದಿ ಬಾಗಿಲು ತೆರೆದಿದೆ.`,
        },
        series: s,
        baseline: { fired: true, rule: 'geofence_exit (corridor)' },
        impact_inr: value * 0.25,
        impact_basis: `${v.cargo?.desc ?? 'Cargo'} ₹${(value / 1e5).toFixed(1)} L × 25% exposure`,
      }),
    }
  },

  DRIVER_FATIGUE(ctx) {
    const { v, now, r, place } = ctx
    const s = series(62, 300000, now, {
      speed_kmh: (i) => Math.max(0, jit(r, 58, 4 + i * 0.18)),
      risk: (i) => Math.min(100, 18 + i * 0.9 + (i > 45 ? (i - 45) * 1.6 : 0) + jit(r, 0, 3)),
    })
    const lang: Lang = v.driver.lang
    const nudgeText: Record<Lang, string> = {
      en: 'Please take a 30-minute break. Safe parking 4 km ahead.',
      hi: 'कृपया 30 मिनट आराम करें। 4 किमी आगे सुरक्षित पार्किंग है।',
      kn: 'ದಯವಿಟ್ಟು 30 ನಿಮಿಷ ವಿಶ್ರಾಂತಿ ಪಡೆಯಿರಿ. 4 ಕಿ.ಮೀ. ಮುಂದೆ ಸುರಕ್ಷಿತ ಪಾರ್ಕಿಂಗ್ ಇದೆ.',
    }
    const bel = jit(r, 0.84, 0.04)
    return {
      incident: base(ctx, 'DRIVER_FATIGUE', 'high', {
        title: 'Driver past safe continuous-driving limit at night',
        life_safety: true,
        belief: bel,
        plausibility: bel + 0.1,
        evidence: [
          ev('driver.fatigue_clock', '5 h 10 min without a 30-minute break', 0.45, 0.88, now - 10 * 60000, 'driver-risk'),
          ev('driver.night', 'Driving through 02:00–05:00', 0.2, 0.9, now - 120 * 60000, 'driver-risk'),
          ev('driver.harsh', 'Harsh braking doubled in the last hour', 0.3, 0.76, now - 8 * 60000, 'driver-risk'),
          ev('driver.speed_variance', 'Speed variance up 2.3× (drifting pace)', 0.15, 0.7, now - 6 * 60000, 'driver-risk'),
        ],
        vetoes: [{ type: 'driver.rest', label: 'No stop longer than 30 min since 21:40', applied: false }],
        action: { code: 'NUDGE_THEN_CALL', label: 'Rest nudge sent in the driver’s language. Call if the truck has not stopped within 15 min.' },
        narrative: {
          en: `${v.driver.name} has driven 5 h 10 min without a 30-minute break, through the 02:00–05:00 window near ${place}. Harsh braking has doubled in the last hour.`,
          hi: `${v.driver.name} बिना 30 मिनट के विश्राम के 5 घंटे 10 मिनट से गाड़ी चला रहे हैं, रात 2 से 5 बजे के बीच। पिछले एक घंटे में अचानक ब्रेक दोगुने हुए हैं।`,
          kn: `${v.driver.name} 30 ನಿಮಿಷದ ವಿರಾಮವಿಲ್ಲದೆ 5 ಗಂಟೆ 10 ನಿಮಿಷ ಚಾಲನೆ ಮಾಡುತ್ತಿದ್ದಾರೆ, ರಾತ್ರಿ 2 ರಿಂದ 5 ರ ನಡುವೆ. ಕಳೆದ ಒಂದು ಗಂಟೆಯಲ್ಲಿ ಹಠಾತ್ ಬ್ರೇಕ್ ದ್ವಿಗುಣಗೊಂಡಿದೆ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'speed > 80 km/h' },
        impact_inr: 0,
        impact_basis: 'Life safety',
      }),
      nudge: { schema: 'nudge.v1', vehicle_id: v.vehicle_id, lang, text: nudgeText[lang], level: 'warn', ts: now },
    }
  },

  CRASH(ctx) {
    const { v, now, r, place } = ctx
    const g = round1(jit(r, 6.1, 0.6))
    const s = series(48, 2500, now, {
      speed_kmh: (i) => (i < 30 ? jit(r, 62, 2) : i === 30 ? 31 : 0),
      accel_g: (i) => (i === 30 ? g : i === 31 ? 2.2 : Math.abs(jit(r, 0.08, 0.06))),
    })
    return {
      incident: base(ctx, 'CRASH', 'critical', {
        title: 'Collision detected, vehicle not moving',
        life_safety: true,
        belief: 0.99,
        plausibility: 1,
        evidence: [
          ev('safety.crash', `${g} g impact`, 0.95, 0.97, now - 40000, 'alert'),
          ev('safety.sos', 'SOS button pressed', 0.9, 0.95, now - 25000, 'normalizer'),
          ev('trip.no_motion', 'Speed 0, no movement for 45 s', 0.4, 0.9, now - 5000, 'trip-state'),
        ],
        vetoes: [],
        action: { code: 'EMERGENCY', label: 'Call the driver and 112, send responders to District hospital, Hosur (8.4 km), notify the insurer.' },
        narrative: {
          en: `${v.label} recorded a ${g} g impact near ${place}, stopped and has not moved. SOS pressed. Nearest hospital: District hospital, Hosur, 8.4 km.`,
          hi: `${v.label} में ${place} के पास ${g} g का झटका दर्ज हुआ, गाड़ी रुकी है और हिल नहीं रही। SOS दबाया गया। निकटतम अस्पताल: जिला अस्पताल होसूर, 8.4 किमी।`,
          kn: `${v.label} ${place} ಬಳಿ ${g} g ಆಘಾತ ದಾಖಲಿಸಿದೆ, ವಾಹನ ನಿಂತಿದೆ ಮತ್ತು ಚಲಿಸುತ್ತಿಲ್ಲ. SOS ಒತ್ತಲಾಗಿದೆ. ಹತ್ತಿರದ ಆಸ್ಪತ್ರೆ: ಹೊಸೂರು ಜಿಲ್ಲಾ ಆಸ್ಪತ್ರೆ, 8.4 ಕಿ.ಮೀ.`,
        },
        series: s,
        baseline: { fired: true, rule: 'crash_g > 4' },
        impact_inr: 0,
        impact_basis: 'Life safety',
      }),
    }
  },

  EV_THERMAL_PRECURSOR(ctx) {
    const { v, now, r, place } = ctx
    const rate = round1(jit(r, 1.8, 0.2))
    const s = series(40, 30000, now, {
      module_max_c: (i) => 33 + (i > 14 ? (i - 14) * rate * 0.5 : 0) + jit(r, 0, 0.2),
      cohort_c: () => 33 + jit(r, 0.4, 0.3),
      dv_mv: (i) => 18 + (i > 18 ? (i - 18) * 2.6 : 0) + jit(r, 0, 1.2),
    })
    return {
      incident: base(ctx, 'EV_THERMAL_PRECURSOR', 'critical', {
        title: 'Battery module heating abnormally while parked',
        life_safety: true,
        belief: jit(r, 0.91, 0.03),
        plausibility: 0.97,
        evidence: [
          ev('ev.thermal_rate', `Module 7 +${rate} °C/min (robust z 8.6 vs 23 parked packs)`, 0.6, 0.83, now - 3 * 60000, 'battery-guardian'),
          ev('ev.voltage_spread', 'Cell-group spread 74 mV (z 5.1)', 0.4, 0.8, now - 2 * 60000, 'battery-guardian'),
          ev('ev.temp_abs', 'Module 7 at 51.4 °C', 0.4, 0.92, now - 30000, 'battery-guardian'),
        ],
        vetoes: [{ type: 'ev.fast_charge', label: 'Not charging, pack current 0 A', applied: false }],
        action: { code: 'ISOLATE_EV', label: 'Tell the driver to move the vehicle away from people and other vehicles. Keep it off the charger and send the hub team.' },
        narrative: {
          en: `Module 7 in ${v.label} is heating ${rate} °C/min while parked at ${place}. Similar parked packs are flat. Cell-voltage spread is 74 mV and widening.`,
          hi: `${v.label} का मॉड्यूल 7, ${place} पर पार्क अवस्था में ${rate} °C प्रति मिनट गर्म हो रहा है। समान पैक स्थिर हैं। सेल-वोल्टेज अंतर 74 mV है और बढ़ रहा है।`,
          kn: `${v.label} ನ ಮಾಡ್ಯೂಲ್ 7, ${place} ನಲ್ಲಿ ನಿಲ್ಲಿಸಿದ್ದಾಗ ನಿಮಿಷಕ್ಕೆ ${rate} °C ಬಿಸಿಯಾಗುತ್ತಿದೆ. ಅದೇ ಸ್ಥಿತಿಯ ಇತರ ಪ್ಯಾಕ್‌ಗಳು ಸ್ಥಿರವಾಗಿವೆ. ಸೆಲ್ ವೋಲ್ಟೇಜ್ ವ್ಯತ್ಯಾಸ 74 mV, ಹೆಚ್ಚುತ್ತಿದೆ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'pack_temp > 60 °C' },
        impact_inr: v.cls === 'ELCV' ? 920000 : 380000,
        impact_basis: `Vehicle value (${v.cls === 'ELCV' ? 'e-LCV' : 'e-3W'}) plus life safety`,
      }),
    }
  },

  BREAKDOWN_RISK(ctx) {
    const { v, now, r, place } = ctx
    const rate = round1(jit(r, 0.6, 0.1))
    const eta = Math.round(jit(r, 16, 3))
    const s = series(40, 30000, now, {
      coolant_c: (i) => 88 + (i > 10 ? (i - 10) * rate * 0.5 : 0) + jit(r, 0, 0.3),
      speed_kmh: () => Math.max(0, jit(r, 34, 5)),
    })
    return {
      incident: base(ctx, 'BREAKDOWN_RISK', 'medium', {
        title: 'Engine will overheat within the next climb',
        belief: jit(r, 0.82, 0.04),
        plausibility: 0.93,
        evidence: [
          ev('health.overheat_forecast', `Coolant +${rate} °C/min → 105 °C in ~${eta} min`, 0.6, 0.8, now - 60000, 'health-prognostics'),
          ev('health.dtc', 'J1939 SPN 977 FMI 7: fan clutch not responding', 0.5, 0.85, now - 9 * 60000, 'health-prognostics'),
        ],
        vetoes: [],
        action: { code: 'SERVICE_AHEAD', label: 'Ease off and stop at a lay-by to cool. Service booked at Tumakuru authorised centre, 18 km ahead.' },
        narrative: {
          en: `Coolant in ${v.label} is rising ${rate} °C/min near ${place} and will reach 105 °C in about ${eta} min. Fan-clutch fault SPN 977 is active.`,
          hi: `${v.label} का कूलेंट ${place} के पास ${rate} °C प्रति मिनट बढ़ रहा है और लगभग ${eta} मिनट में 105 °C तक पहुँचेगा। फैन-क्लच फॉल्ट SPN 977 सक्रिय है।`,
          kn: `${v.label} ನ ಕೂಲೆಂಟ್ ${place} ಬಳಿ ನಿಮಿಷಕ್ಕೆ ${rate} °C ಏರುತ್ತಿದೆ, ಸುಮಾರು ${eta} ನಿಮಿಷದಲ್ಲಿ 105 °C ತಲುಪಲಿದೆ. ಫ್ಯಾನ್ ಕ್ಲಚ್ ದೋಷ SPN 977 ಸಕ್ರಿಯವಾಗಿದೆ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'coolant > 105 °C' },
        impact_inr: 2500 * 8 + 6500,
        impact_basis: '8 h downtime × ₹2,500/h + tow ₹6,500',
      }),
    }
  },

  OVERLOAD(ctx) {
    const { v, now, r, place } = ctx
    const permit = (v.permit_gvw_kg ?? 49000) / 1000
    const gross = round1(permit + jit(r, 3, 0.4))
    const over = Math.ceil(gross - permit)
    const fine = 20000 + 2000 * over
    const s = series(30, 20000, now, {
      load_t: (i) => (i < 8 ? 14 + i * 2.2 : Math.min(gross, 14 + 8 * 2.2 + (i - 8) * 1.1)) + jit(r, 0, 0.1),
      permit_t: () => permit,
      speed_kmh: (i) => (i < 26 ? 0 : jit(r, 12, 4)),
    })
    return {
      incident: base(ctx, 'OVERLOAD', 'medium', {
        title: 'Departed above permitted gross weight',
        belief: 0.96,
        plausibility: 0.99,
        evidence: [ev('load.overload', `Gross ${gross} t on a ${permit} t permit`, 0.9, 0.95, now - 60000, 'load-watch')],
        vetoes: [],
        action: { code: 'HOLD_GATE', label: `Hold at the depot gate and offload ${over} t before departure.` },
        narrative: {
          en: `${v.label} is leaving ${place} at ${gross} t on a ${permit} t permit. Fine exposure ₹${fine.toLocaleString('en-IN')} under MV Act s.194(1).`,
          hi: `${v.label} ${place} से ${gross} टन वज़न के साथ निकल रहा है, जबकि परमिट ${permit} टन का है। MV एक्ट धारा 194(1) के तहत ₹${fine.toLocaleString('en-IN')} जुर्माने का जोखिम।`,
          kn: `${v.label} ${place} ನಿಂದ ${gross} ಟನ್ ತೂಕದೊಂದಿಗೆ ಹೊರಡುತ್ತಿದೆ, ಪರ್ಮಿಟ್ ${permit} ಟನ್ ಮಾತ್ರ. MV ಕಾಯ್ದೆ ಸೆಕ್ಷನ್ 194(1) ಅಡಿ ₹${fine.toLocaleString('en-IN')} ದಂಡದ ಅಪಾಯ.`,
        },
        series: s,
        baseline: { fired: false, rule: 'no load rule in baseline' },
        impact_inr: fine,
        impact_basis: `₹20,000 + ₹2,000 × ${over} t (MV Act 2019)`,
      }),
    }
  },
}

export function buildSuppression(kind: 'slosh' | 'refuel', ctx: Ctx): Suppression {
  return {
    schema: 'suppression.v1',
    id: `sup_${kind}_${ctx.v.vehicle_id.slice(-4)}_${ctx.seq}`,
    vehicle_id: ctx.v.vehicle_id,
    vehicle_label: ctx.v.label,
    playbook: 'FUEL_THEFT',
    reason:
      kind === 'slosh'
        ? 'Fuel reading swung 24 L on road works, then recovered. Slosh veto applied.'
        : 'Refuel of 220 L matched a 220 L fuel-card transaction at the HP station.',
    belief: kind === 'slosh' ? 0.14 : 0.02,
    baseline_fired: kind === 'slosh',
    veto_type: kind === 'slosh' ? 'fuel.slosh_likely' : 'fuel.card_match',
    ts: ctx.now,
  }
}
