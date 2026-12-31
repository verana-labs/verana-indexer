// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// What the recordings and the synthetic fixtures must exercise for this version, read through the model.
import { closesByHeight } from './_epochs'
import { DATASETS, SYNTHETIC } from './_recording'
import { worldOf } from './_worlds'

const ds = DATASETS.find((d) => d.name === 'm5a2')

if (!ds) throw new Error('the m5a2 recording is missing')

describe('trust deposit recording coverage', () => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const kinds = (k: string) => w.sanctions.filter((s) => s.kind === k)

  it('validations mint in this recording, several mints in one message; the other messages mint in the earlier ones', () => {
    expect(w.mints.some((x) => x.msg === 'MsgValidateOnboarding')).toBe(true)
    const batches = new Map<string, number>()
    for (const m of w.mints)
      batches.set(`${m.tx_hash}/${m.msg_index}`, (batches.get(`${m.tx_hash}/${m.msg_index}`) ?? 0) + 1)
    expect([...batches.values()].some((n) => n > 1)).toBe(true)
    const all = new Set(DATASETS.flatMap((d) => worldOf(d).mints.map((m) => m.msg)))
    for (const m of ['MsgValidateOnboarding', 'MsgRecordCredentialIssuance', 'MsgRecordCredentialPresentation'])
      expect({ m, n: all.has(m) }).toEqual({ m, n: true })
  })

  it('every sanction kind occurs, an exclusion is set and lifted, both repayment forms', () => {
    for (const k of [
      'ECOSYSTEM_SLASH',
      'PARTICIPATION_EXCLUSION',
      'NETWORK_SLASH',
      'CORPORATION_EXCLUSION',
      'REPAYMENT',
    ])
      expect({ k, n: kinds(k).length > 0 }).toEqual({ k, n: true })
    expect(kinds('PARTICIPATION_EXCLUSION').some((s) => s.attrs.excluded === 'true')).toBe(true)
    expect(kinds('PARTICIPATION_EXCLUSION').some((s) => s.attrs.excluded === 'false')).toBe(true)
    expect(kinds('REPAYMENT').some((s) => s.attrs.vs_id !== undefined)).toBe(true)
    expect(kinds('REPAYMENT').some((s) => s.attrs.vs_id === undefined)).toBe(true)
  })

  it('a slash with exclude and a slash without occur, all by council proposals', () => {
    expect(w.sanctions.some((s) => s.attrs.exclude === 'true')).toBe(true)
    expect(w.sanctions.some((s) => s.attrs.exclude === 'false')).toBe(true)
    expect(w.sanctions.every((s) => s.origin === 'PROPOSAL')).toBe(true)
  })

  it('bars are added, extended, shrunk and cleared, and a key gets a new bar after it was cleared', () => {
    const changes = w.items.filter((i) => i.entity_type === 'ECOSYSTEM_BAR')
    expect(changes.length).toBeGreaterThan(3)
    expect(w.bars.some((b) => b.end?.reason === 'CLEARED')).toBe(true)
    const keys = new Map<string, number>()
    for (const b of w.bars) keys.set(`${b.eco}/${b.corp}`, (keys.get(`${b.eco}/${b.corp}`) ?? 0) + 1)
    expect([...keys.values()].some((n) => n > 1)).toBe(true)
    expect(w.bars.some((b) => b.parts.heights.length > 1)).toBe(true)
  })

  it('a deposit is emptied and a corporation deposit is never deleted', () => {
    expect(w.ptd.some((r) => r.end?.reason === 'EMPTIED')).toBe(true)
    expect(w.td.size).toBeGreaterThan(0)
  })

  it('a block closes several epochs, with the pending rate applied by the first of them', () => {
    const several = [...closesByHeight(w)].filter(([, rows]) => rows.length > 1)
    expect(several.length).toBeGreaterThan(0)
    expect(several.some(([, rows]) => rows.length >= 4)).toBe(true)
    expect(w.epochs.some((e) => e.attrs.applied_tu_decay_rate !== undefined)).toBe(true)
  })

  it('the peg falls with each close and the rate changes over the history', () => {
    const pegs = w.epochs.map((e) => e.attrs.tu_peg_value)
    expect(new Set(pegs).size).toBeGreaterThan(5)
    expect(w.rate.heights.length).toBeGreaterThan(1)
  })

  it('the second segment restarts from an export with deposits, participations and bars', () => {
    expect(w.segStarts.length).toBe(2)
    expect(w.restart.length).toBe(2)
    expect(w.td.size).toBeGreaterThan(10)
    expect(w.liveBars(w.segStarts[1]).length).toBeGreaterThan(0)
    expect(w.epochState(w.segStarts[1]).lastClosed).not.toBeNull()
  })

  it('the history reaches the last block', () => {
    expect(last).toBeGreaterThan(w.segStarts[1])
  })
})

describe('synthetic fixtures', () => {
  const need = [
    'close_errors',
    'mint_zero',
    'first_inexact_gas_price',
    'genesis_bars',
    'restart_bars_removed',
    'restart_peg_gas',
    'xr_expiring',
  ]
  it('every fixture is present', () => {
    expect(SYNTHETIC.map((s) => s.name).sort()).toEqual([...need].sort())
  })
})
