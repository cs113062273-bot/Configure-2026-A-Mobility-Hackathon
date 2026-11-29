import type { Playbook } from '../data/contract'

type P = { size?: number }
const S = ({ size = 18, children }: P & { children: React.ReactNode }) => (
  <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth={1.8} strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    {children}
  </svg>
)

export const IconCommand = (p: P) => (
  <S {...p}><path d="M3 6.5 9 4l6 2.5L21 4v13.5L15 20l-6-2.5L3 20z" /><path d="M9 4v13.5M15 6.5V20" /></S>
)
export const IconPipeline = (p: P) => (
  <S {...p}><rect x="3" y="4" width="6" height="5" rx="1.2" /><rect x="15" y="4" width="6" height="5" rx="1.2" /><rect x="9" y="15" width="6" height="5" rx="1.2" /><path d="M6 9v2.5a1.5 1.5 0 0 0 1.5 1.5h9a1.5 1.5 0 0 0 1.5-1.5V9M12 13v2" /></S>
)
export const IconFleet = (p: P) => (
  <S {...p}><path d="M2.5 15V7.5a1 1 0 0 1 1-1H14v8.5" /><path d="M14 9.5h3.6l3 3.2V15H14" /><circle cx="6.5" cy="16.5" r="1.8" /><circle cx="17" cy="16.5" r="1.8" /><path d="M8.3 16.5h6.9" /></S>
)
export const IconLab = (p: P) => (
  <S {...p}><path d="M9 3h6M10 3v6.2L4.8 18.4A1.8 1.8 0 0 0 6.4 21h11.2a1.8 1.8 0 0 0 1.6-2.6L14 9.2V3" /><path d="M7.5 14.5h9" /></S>
)
export const IconClose = (p: P) => (
  <S {...p}><path d="M6 6l12 12M18 6 6 18" /></S>
)
export const IconSearch = (p: P) => (
  <S {...p}><circle cx="11" cy="11" r="6.5" /><path d="m20 20-4.2-4.2" /></S>
)
export const IconShield = (p: P) => (
  <S {...p}><path d="M12 3 20 6.5v5.8c0 4.6-3.3 7.8-8 9.2-4.7-1.4-8-4.6-8-9.2V6.5z" /><path d="m8.8 12.2 2.2 2.2 4.4-4.6" /></S>
)
export const IconCheck = (p: P) => (
  <S {...p}><path d="m5 12.5 4.5 4.5L19 7.5" /></S>
)
export const IconMinus = (p: P) => (
  <S {...p}><circle cx="12" cy="12" r="8" /><path d="M8.5 12h7" /></S>
)
export const IconPlay = (p: P) => (
  <S {...p}><path d="M7 5.5v13l11-6.5z" /></S>
)
export const IconPin = (p: P) => (
  <S {...p}><path d="M12 21s-6.5-6-6.5-11a6.5 6.5 0 0 1 13 0c0 5-6.5 11-6.5 11z" /><circle cx="12" cy="10" r="2.3" /></S>
)

const PB: Record<Playbook, React.ReactNode> = {
  FUEL_THEFT: <><path d="M5 20V5.5A1.5 1.5 0 0 1 6.5 4h6A1.5 1.5 0 0 1 14 5.5V20M3.5 20h12" /><path d="M14 9h2a1.5 1.5 0 0 1 1.5 1.5v5a1.5 1.5 0 0 0 3 0V8l-2.5-2.5" /><path d="M7.5 8h4" /></>,
  MICRO_SIPHON: <><path d="M12 3.5s-5 5.6-5 9.2a5 5 0 0 0 10 0c0-3.6-5-9.2-5-9.2z" /><path d="M9.5 13.5h5" /></>,
  SHORT_FILL: <><rect x="4" y="3.5" width="10" height="17" rx="1.5" /><path d="M7 7.5h4M7 11h4M7 14.5h2" /><path d="m17 9 3 3-3 3M14 12h6" /></>,
  CARGO_TAMPER: <><path d="M3.5 7.5 12 3.5l8.5 4v9L12 20.5 3.5 16.5z" /><path d="M3.5 7.5 12 11.5l8.5-4M12 11.5v9" /></>,
  DRIVER_FATIGUE: <><circle cx="12" cy="12" r="8.5" /><path d="M8 10.5c.8-.7 1.6-.7 2.4 0M13.6 10.5c.8-.7 1.6-.7 2.4 0M9 15.5c1.8 1 4.2 1 6 0" /></>,
  CRASH: <><path d="m12 3 2 5.5 5.5-1.8-3 5 4 3.3-5.6.6.4 5.4L12 17.6 8.7 21l.4-5.4-5.6-.6 4-3.3-3-5L10 8.5z" /></>,
  EV_THERMAL_PRECURSOR: <><rect x="3.5" y="7" width="15" height="10" rx="1.8" /><path d="M18.5 10.5h2v3h-2" /><path d="m11.5 8.8-2.2 3.4h3.2l-2.2 3.4" /></>,
  BREAKDOWN_RISK: <><path d="M14.5 6.5a4 4 0 0 0-5.3 5.3L4 17l3 3 5.2-5.2a4 4 0 0 0 5.3-5.3l-2.5 2.5-2.5-.5-.5-2.5z" /></>,
  OVERLOAD: <><path d="M12 4v16M5 20h14" /><path d="M5 8h14M5 8l-2.5 6a2.5 2.5 0 0 0 5 0zM19 8l-2.5 6a2.5 2.5 0 0 0 5 0z" /></>,
}

export const PlaybookIcon = ({ playbook, size = 16 }: { playbook: Playbook; size?: number }) => <S size={size}>{PB[playbook]}</S>

export const Logo = () => (
  <svg className="rail-logo" viewBox="0 0 32 32" aria-label="PRAHARI">
    <path d="M16 4 26.5 8.2v7.3c0 6.2-4.4 10.4-10.5 12C9.9 25.9 5.5 21.7 5.5 15.5V8.2z" fill="none" stroke="#8fb0ff" strokeWidth="2" strokeLinejoin="round" />
    <circle cx="16" cy="15.5" r="3.4" fill="#ffc21a" />
    <circle cx="16" cy="15.5" r="6.6" fill="none" stroke="#8fb0ff" strokeOpacity="0.35" strokeWidth="1.2" />
  </svg>
)
