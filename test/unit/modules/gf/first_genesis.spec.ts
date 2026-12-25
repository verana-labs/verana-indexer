import { describe, expect, test } from '@jest/globals'
import { unsetTime, wholeSecondsNs } from '../../../../src/modules/_values'
import { documentRecord, versionRecord } from '../../../../src/modules/co/seed'
import { seedTime, versionsAtGenesis } from '../../../../src/modules/gf/first_genesis'

const SEC = 1000000000n
const T = 1764597200n * SEC
const GENESIS = T + 123456789n

describe('first-genesis times (A3)', () => {
  test('the zero time and null are unset', () => {
    for (const v of ['0001-01-01T00:00:00Z', '0001-01-01T00:00:00.000000000Z', null, undefined, ''])
      expect(unsetTime(v)).toBe(true)
    expect(unsetTime('2025-12-01T13:53:20Z')).toBe(false)
  })

  test('G13 an unset time of a version created at genesis is the genesis time in whole seconds', () => {
    expect(seedTime('0001-01-01T00:00:00Z', GENESIS, true)).toBe(T)
    expect(seedTime(null, GENESIS, true)).toBe(T)
  })

  test('a time equal to the genesis time is truncated for a version created at genesis, as the node stores it', () => {
    expect(seedTime('2025-12-01T13:53:20.123456789Z', GENESIS, true)).toBe(T)
  })

  test('another version keeps the time it carries and null stays null', () => {
    expect(seedTime('2025-12-01T13:53:20.123456789Z', GENESIS, false)).toBe(GENESIS)
    expect(seedTime('2025-12-01T13:50:00Z', GENESIS, true)).toBe(1764597000n * SEC)
    expect(seedTime('0001-01-01T00:00:00Z', GENESIS, false)).toBeNull()
    expect(seedTime(null, GENESIS, false)).toBeNull()
  })

  test('truncation rounds toward the earlier second, also before 1970', () => {
    expect(wholeSecondsNs(T + 999999999n)).toBe(T)
    expect(wholeSecondsNs(T)).toBe(T)
    expect(wholeSecondsNs(-1n)).toBe(-SEC)
    expect(wholeSecondsNs(-SEC)).toBe(-SEC)
  })

  test('the versions created at genesis are the first network version and version 1 of each corporation', () => {
    const state = {
      gf: {
        network_governance: { network_governance_framework_versions: ['1', '8'] },
        versions: [
          { id: '1', ecosystem_id: '0', corporation_id: '0', version: 1 },
          { id: '2', ecosystem_id: '0', corporation_id: '1', version: 1 },
          { id: '3', ecosystem_id: '0', corporation_id: '1', version: 2 },
          { id: '4', ecosystem_id: '5', corporation_id: '0', version: 1 },
          { id: '8', ecosystem_id: '0', corporation_id: '0', version: 2 },
        ],
      },
    }
    expect([...versionsAtGenesis(state)].sort()).toEqual(['1', '2'])
    expect(versionsAtGenesis({}).size).toBe(0)
    expect(
      versionsAtGenesis({ gf: { network_governance: { network_governance_framework_versions: [] }, versions: [] } })
        .size
    ).toBe(0)
  })
})

describe('shared version and document records', () => {
  const zero = '0001-01-01T00:00:00Z'
  const first = new Set(['2'])

  test('a first-genesis version and its document take the genesis time, an ecosystem version keeps its own', () => {
    expect(
      versionRecord({ id: '2', corporation_id: '1', version: 1, created: zero, active_since: zero }, GENESIS, first)
        .fields
    ).toMatchObject({
      created: T,
      active_since: T,
    })
    expect(documentRecord({ id: '5', gfv_id: '2', created: zero }, GENESIS, first).fields.created).toBe(T)
    const own = versionRecord(
      { id: '4', ecosystem_id: '5', version: 1, created: '2025-12-01T13:50:00Z', active_since: zero },
      GENESIS,
      first
    )
    expect(own.fields).toMatchObject({ created: 1764597000n * SEC, active_since: null })
    expect(own.fields).not.toHaveProperty('acceptance_deadline')
    expect(() => versionRecord({ id: '4', ecosystem_id: '5', version: 1, created: zero }, GENESIS, first)).toThrow()
  })
})
