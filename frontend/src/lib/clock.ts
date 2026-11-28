// Event time. The live pipeline runs a simulated fleet whose clock can run faster than wall
// time (SIM_SPEED); every timestamp it produces is in that clock. pulse.sim_clock carries
// the latest simulated time and speed, and the console extrapolates between pulses so
// "x min ago", the timeline and the header clock all read in the fleet's own time.
let anchor: { sim: number; at: number; speed: number } | null = null

export function setSimClock(sim: number, speed: number) {
  anchor = { sim, at: Date.now(), speed: speed > 0 ? speed : 1 }
}

export function simNow(): number {
  if (!anchor) return Date.now()
  return anchor.sim + (Date.now() - anchor.at) * anchor.speed
}

export function simSpeed(): number {
  return anchor?.speed ?? 1
}
