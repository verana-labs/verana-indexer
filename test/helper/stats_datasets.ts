import { existsSync } from 'node:fs'
import path from 'node:path'
import {
  M0_DIR,
  M2_DIR,
  M3A_DIR,
  M3B_DIR,
  M4_DIR,
  M5A1_DIR,
  M5A2_DIR,
  M5B_DIR,
  M6_DIR,
  M7_DIR,
  M7_SYNTHETIC_DIR,
} from './recordings'

export interface StatsDataset {
  name: string
  // segment files in chain order; the first one starts a chain, the others restart it
  files: string[]
}

const seg = (dir: string, n: number): string => path.join(dir, `seg${n}.jsonl.gz`)
const synth = (dir: string, ...names: string[]): string[] => names.map((n) => path.join(dir, 'synthetic', n))

const REPO: [string, string][] = [
  ['m0', M0_DIR],
  ['m2', M2_DIR],
  ['m3a', M3A_DIR],
  ['m3b', M3B_DIR],
  ['m4', M4_DIR],
  ['m5a1', M5A1_DIR],
  ['m5a2', M5A2_DIR],
  ['m6', M6_DIR],
  ['m5b', M5B_DIR],
]

const present = (files: string[]): boolean => files.every((f) => existsSync(f))

// Every recording of the repo with its restart, the synthetic runs that restart or start a chain, and the statistics run
// with its retimed segments
export function statsDatasets(): StatsDataset[] {
  const out: [string, string[]][] = REPO.map(([name, dir]) => [name, [seg(dir, 1), seg(dir, 2)]])
  const after = (name: string, dir: string, ...runs: string[]): void => {
    out.push([name, [seg(dir, 1), ...synth(dir, ...runs)]])
  }
  after('m5a1_restart_removed', M5A1_DIR, 'run-restart-removed.jsonl.gz')
  after('m5a1_restart_after_skip', M5A1_DIR, 'blocks-expire-skipped.jsonl.gz', 'run-restart-after-skip.jsonl.gz')
  after('m5a2_genesis_bars', M5A2_DIR, 'run-genesis-bars.jsonl.gz')
  after('m5a2_bars_removed', M5A2_DIR, 'run-genesis-restart-bars-removed.jsonl.gz')
  after('m5a2_peg_gas', M5A2_DIR, 'run-genesis-restart-peg-gas.jsonl.gz')
  after('m5a2_xr_expiring', M5A2_DIR, 'run-genesis-xr-expiring.jsonl.gz')
  after('m5b_roles_barred', M5B_DIR, 'run-roles-barred.jsonl.gz')
  after('m6_restart_removed', M6_DIR, 'run-restart-removed.jsonl.gz')
  after('m6_restart_after_skip', M6_DIR, 'blocks-expire-skipped.jsonl.gz', 'run-restart-after-skip.jsonl.gz')
  after('m6_di_at_genesis', M6_DIR, 'run-di-due-at-genesis.jsonl.gz')
  after('m6_di_backlog', M6_DIR, 'run-di-due-backlog.jsonl.gz')
  out.push(['m5a1_due_at_genesis', synth(M5A1_DIR, 'run-ac-due-at-genesis.jsonl.gz')])
  out.push(['m5a1_due_backlog', synth(M5A1_DIR, 'run-ac-due-backlog.jsonl.gz')])
  out.push(['m5a2_first_inexact_gas', synth(M5A2_DIR, 'run-genesis-first-inexact-gasprice.jsonl.gz')])
  const one = (f: string): string => path.join(M7_DIR, f)
  const run = (f: string): string => path.join(M7_SYNTHETIC_DIR, f)
  out.push(['m7', [one('seg1.jsonl.gz'), one('seg2.jsonl.gz')]])
  out.push(['m7_day_midnight', [one('seg1.jsonl.gz'), run('time-day-midnight.jsonl.gz')]])
  out.push(['m7_month_start', [one('seg1.jsonl.gz'), run('time-month-start.jsonl.gz')]])
  out.push(['m7_year_end', [one('seg1.jsonl.gz'), run('time-year-end-edge.jsonl.gz')]])
  out.push(['m7_year_start', [one('seg1.jsonl.gz'), run('time-year-start.jsonl.gz')]])
  out.push([
    'm7_idle_month',
    [one('seg1.jsonl.gz'), run('time-month-start.jsonl.gz'), run('idle-days-after-month-start.jsonl.gz')],
  ])
  out.push([
    'm7_idle_year',
    [one('seg1.jsonl.gz'), run('time-year-end-edge.jsonl.gz'), run('idle-days-after-year-end-edge.jsonl.gz')],
  ])
  out.push([
    'm7_restart_across_day',
    [run('restart-across-day-seg1.jsonl.gz'), run('restart-across-day-seg2.jsonl.gz')],
  ])
  return out.filter(([, files]) => present(files)).map(([name, files]) => ({ name, files }))
}
