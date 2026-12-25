import type { Granularity } from './metrics'

const NS_MS = BigInt(1_000_000)
export const HOUR_NS = BigInt(3_600_000_000_000)
const DAY_NS = BigInt(86_400_000_000_000)

const nsOf = (ms: number): bigint => BigInt(ms) * NS_MS
const floorMod = (a: bigint, m: bigint): bigint => ((a % m) + m) % m
const msOf = (ns: bigint): number => Number((ns - floorMod(ns, NS_MS)) / NS_MS)

// The first of a month; `Date.UTC` would read the years 0 to 99 as 1900 to 1999
function monthStartMs(year: number, month: number): number {
  const d = new Date(0)
  d.setUTCFullYear(year, month, 1)
  return d.getTime()
}

// Start of the bucket of a block time, UTC
export function bucketStartNs(timeNs: bigint, granularity: Granularity): bigint {
  if (granularity === 'HOUR') return timeNs - floorMod(timeNs, HOUR_NS)
  if (granularity === 'DAY') return timeNs - floorMod(timeNs, DAY_NS)
  const d = new Date(msOf(timeNs))
  return nsOf(monthStartMs(d.getUTCFullYear(), d.getUTCMonth()))
}

// Start of the next bucket
export function nextBucketNs(startNs: bigint, granularity: Granularity): bigint {
  if (granularity === 'HOUR') return startNs + HOUR_NS
  if (granularity === 'DAY') return startNs + DAY_NS
  const d = new Date(msOf(startNs))
  return nsOf(monthStartMs(d.getUTCFullYear(), d.getUTCMonth() + 1))
}

export interface Tile {
  granularity: Granularity
  startNs: bigint
}

// The smallest combination of month, day and hour buckets that covers [fromNs, untilNs): from the hour of `fromNs`, a
// whole month when the walk stands on a month start and the month ends at or before `untilNs`, else a whole day, else one
// hour. An hour that starts before `untilNs` is included whole.
export function tileRange(fromNs: bigint, untilNs: bigint): Tile[] {
  const tiles: Tile[] = []
  let cur = bucketStartNs(fromNs, 'HOUR')
  while (cur < untilNs) {
    const onDay = cur === bucketStartNs(cur, 'DAY')
    const onMonth = cur === bucketStartNs(cur, 'MONTH')
    if (onMonth && nextBucketNs(cur, 'MONTH') <= untilNs) {
      tiles.push({ granularity: 'MONTH', startNs: cur })
      cur = nextBucketNs(cur, 'MONTH')
    } else if (onDay && nextBucketNs(cur, 'DAY') <= untilNs) {
      tiles.push({ granularity: 'DAY', startNs: cur })
      cur = nextBucketNs(cur, 'DAY')
    } else {
      tiles.push({ granularity: 'HOUR', startNs: cur })
      cur = nextBucketNs(cur, 'HOUR')
    }
  }
  return tiles
}

// Consecutive tiles of one granularity as one run of bucket starts [fromNs, untilNs)
export interface TileRun {
  granularity: Granularity
  fromNs: bigint
  untilNs: bigint
}

export function runsOf(tiles: Tile[]): TileRun[] {
  const runs: TileRun[] = []
  for (const t of tiles) {
    const last = runs[runs.length - 1]
    const end = nextBucketNs(t.startNs, t.granularity)
    if (last && last.granularity === t.granularity && last.untilNs === t.startNs) last.untilNs = end
    else runs.push({ granularity: t.granularity, fromNs: t.startNs, untilNs: end })
  }
  return runs
}

// The rows of one granularity whose bucket start lies in [fromNs, untilNs)
export const explicitRun = (granularity: Granularity, fromNs: bigint, untilNs: bigint): TileRun[] => [
  { granularity, fromNs, untilNs },
]
