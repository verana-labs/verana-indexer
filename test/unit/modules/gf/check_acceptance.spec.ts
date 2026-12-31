import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import {
  checkEcosystem,
  type EcosystemRows,
  inGrace,
  networkVersionInForce,
  ngfPending,
  type VersionRow,
} from '../../../../src/modules/gf/check_acceptance'
import {
  ecosystemTuple,
  networkTuple,
  reviveEcosystemRows,
  reviveNetworkRows,
  type Vector,
} from '../../../helper/gf_replay_model'

const SEC = 1000000000n
const T = 1764597200n * SEC
const at = (s: number): bigint => T + BigInt(s) * SEC

const version = (gfvId: number, v: number, since: number | null, deadline: number | null = null): VersionRow => ({
  gfvId,
  version: v,
  activeSince: since === null ? null : at(since),
  acceptanceDeadline: deadline === null ? null : at(deadline),
})

const rows = (over: Partial<EcosystemRows> = {}): EcosystemRows => ({
  activeVersion: 2,
  acceptanceDeadline: at(100),
  controller: 9,
  versionRow: version(21, 2, 50, 100),
  acceptance: { id: 5, version: 2, accepted: at(60) },
  ...over,
})

describe('Check Acceptance of an ecosystem (GF-QRY-6 steps 1 to 5)', () => {
  test('step 3 an acceptance of the version in force is accepted and passes', () => {
    expect(checkEcosystem(rows(), 4, at(70))).toEqual({
      controllerCorporationId: 9,
      isController: false,
      versionInForce: 2,
      versionInForceGfvId: 21,
      activeSince: at(50),
      acceptanceDeadline: at(100),
      acceptedVersion: 2,
      acceptedAt: at(60),
      accepted: true,
      inGrace: false,
      passes: true,
    })
  })

  test('step 4 a stale acceptance is in grace until the deadline and the deadline itself is out', () => {
    const stale = rows({ acceptance: { id: 5, version: 1, accepted: at(10) } })
    expect(checkEcosystem(stale, 4, at(99))).toMatchObject({ accepted: false, inGrace: true, passes: true })
    expect(checkEcosystem(stale, 4, at(100))).toMatchObject({ accepted: false, inGrace: false, passes: false })
    expect(checkEcosystem(stale, 4, at(101))).toMatchObject({ inGrace: false, passes: false })
  })

  test('A7 the grace is judged at t, not at the time of the evaluated block', () => {
    const stale = rows({ acceptance: { id: 5, version: 1, accepted: at(10) } })
    expect(checkEcosystem(stale, 4, at(100) - 1n).inGrace).toBe(true)
    expect(checkEcosystem(stale, 4, at(100)).inGrace).toBe(false)
  })

  test('step 4 without an acceptance there is no grace, and without a deadline either', () => {
    expect(checkEcosystem(rows({ acceptance: null }), 4, at(70))).toMatchObject({
      acceptedVersion: null,
      acceptedAt: null,
      accepted: false,
      inGrace: false,
      passes: false,
    })
    const stale = { acceptance: { id: 5, version: 1, accepted: at(10) } }
    expect(
      checkEcosystem(rows({ ...stale, acceptanceDeadline: null, versionRow: version(21, 2, 50) }), 4, at(70))
    ).toMatchObject({ inGrace: false, passes: false, acceptanceDeadline: null })
  })

  test('step 1 the controller passes with no acceptance, and its own row changes nothing', () => {
    const none = checkEcosystem(rows({ acceptance: null }), 9, at(500))
    expect(none).toMatchObject({ isController: true, accepted: false, inGrace: false, passes: true })
    expect(checkEcosystem(rows(), 9, at(70))).toMatchObject({ isController: true, accepted: true, passes: true })
    expect(checkEcosystem(rows({ controller: null }), 9, at(70)).isController).toBe(false)
  })

  test('step 2 the deadline is the one kept for the version in force, the ecosystem value when none is kept', () => {
    expect(checkEcosystem(rows({ versionRow: version(21, 2, 50, 120) }), 4, at(70)).acceptanceDeadline).toBe(at(120))
    expect(checkEcosystem(rows({ versionRow: version(21, 2, 50) }), 4, at(70)).acceptanceDeadline).toBe(at(100))
  })

  test('A2 an active version without a row is served from the ecosystem alone', () => {
    const stale = rows({ versionRow: null, acceptance: { id: 5, version: 1, accepted: at(10) } })
    expect(checkEcosystem(stale, 4, at(70))).toMatchObject({
      versionInForce: 2,
      versionInForceGfvId: null,
      activeSince: null,
      acceptanceDeadline: at(100),
      inGrace: true,
    })
  })

  test('an acceptance newer than the version in force is not accepted', () => {
    expect(checkEcosystem(rows({ acceptance: { id: 5, version: 3, accepted: at(10) } }), 4, at(70)).accepted).toBe(
      false
    )
  })
})

describe('the network rule (GF-CHECK-1)', () => {
  const versions = [version(1, 1, 1), version(8, 2, 20, 60), version(11, 3, null)]
  const inForce = networkVersionInForce(versions)

  test('A13 the version in force is the last listed one whose active_since is set', () => {
    expect(inForce).toEqual(versions[1])
    expect(networkVersionInForce([version(1, 1, null)])).toBeNull()
    expect(networkVersionInForce([])).toBeNull()
  })

  test('an acceptance of the version in force is not pending', () => {
    expect(ngfPending(2, inForce)).toBe(false)
    expect(ngfPending(1, inForce)).toBe(true)
  })

  test('A11 a pending corporation is in grace before the deadline, whatever it accepted before', () => {
    expect(inGrace(true, at(60), at(59))).toBe(true)
    expect(inGrace(true, at(60), at(60))).toBe(false)
    expect(inGrace(true, null, at(30))).toBe(false)
    expect(inGrace(false, at(60), at(30))).toBe(false)
  })

  test('with no version in force every corporation is pending', () => {
    expect(ngfPending(1, networkVersionInForce([]))).toBe(true)
  })
})

interface Vectors {
  vectors: Vector[]
}

describe('recorded cases (the m3b recording, flips of the kit inventory)', () => {
  const { vectors } = JSON.parse(
    readFileSync(path.join(__dirname, '..', '..', '..', 'fixtures', 'm3b', 'ca_vectors.json'), 'utf8')
  ) as Vectors

  test('the set holds ecosystem and network cases, the deadline crossings among them', () => {
    expect(vectors.filter((v) => v.kind === 'ecosystem').length).toBeGreaterThan(20)
    expect(vectors.filter((v) => v.kind === 'network').length).toBeGreaterThan(8)
    expect(vectors.filter((v) => v.name.includes('deadline passed')).length).toBeGreaterThan(5)
  })

  test.each(vectors.map((v) => [v.name, v] as const))('%s', (_name, v) => {
    const t = BigInt(v.t)
    const got =
      v.kind === 'ecosystem'
        ? ecosystemTuple(reviveEcosystemRows(JSON.parse(v.rows) as Record<string, unknown>), v.corporation, t)
        : networkTuple(reviveNetworkRows(JSON.parse(v.rows) as Record<string, unknown>), v.accepted as number, t)
    expect(got).toBe(v.expect)
  })
})
