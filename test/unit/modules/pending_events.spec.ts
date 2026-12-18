import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { dispatchKey, VPR_MODULES } from '../../../src/core/apply/event_key'
import { buildRegistry, loadRegistry } from '../../../src/core/registry'
import { defineModule, type ModuleDef } from '../../../src/core/types'
import { M2_TODO } from '../../../src/modules/_m2_todo'
import { M3A_TODO, m3aTodo } from '../../../src/modules/_m3a_todo'
import { PENDING_EVENTS } from '../../../src/modules/_pending/events'
import { pendingSkips } from '../../../src/modules/_pending/skips'
import { parseEventsTsv, pendingEvents } from '../../../src/scripts/pending_events'
import { chainEvent } from '../../db/core/harness'

const rows = parseEventsTsv(readFileSync(path.join(__dirname, '..', '..', 'fixtures', 'v5', 'events.tsv'), 'utf8'))
const vprRows = rows.filter((r) => r.module !== 'sdk' && r.type !== '(none)' && r.status !== 'skip')
const specKeys = new Set(vprRows.map((r) => `${r.module}/${r.type}`))

interface Audit {
  neither: string[]
  unlisted: string[]
}

// Every VPR event of the table is handled or skipped; no VPR handler or skip names an event the table lacks
function audit(modules: ModuleDef[]): Audit {
  const covered = new Set<string>()
  const unlisted: string[] = []
  for (const mod of modules) {
    for (const key of [...Object.keys(mod.handlers), ...mod.skips]) {
      covered.add(key)
      if (VPR_MODULES.has(key.split('/')[0]) && !specKeys.has(key)) unlisted.push(key)
    }
  }
  return { neither: [...specKeys].filter((k) => !covered.has(k)).sort(), unlisted: unlisted.sort() }
}

describe('pending events (closed world)', () => {
  test('every VPR event of events.tsv is handled or skipped and no other VPR key is registered', async () => {
    const registry = await loadRegistry()
    expect(audit(registry.modules)).toEqual({ neither: [], unlisted: [] })
  })

  test('an event handled by no module and skipped by none is reported', async () => {
    const registry = await loadRegistry()
    const cut = registry.modules.map((m) =>
      m.name === 'de'
        ? {
            ...m,
            skips: m.skips.filter((k) => k !== 'co/set_sponsor'),
            handlers: Object.fromEntries(Object.entries(m.handlers).filter(([k]) => k !== 'co/set_sponsor')),
          }
        : m
    )
    expect(audit(cut).neither).toEqual(['co/set_sponsor'])
  })

  test('a VPR key the table does not list is reported', async () => {
    const registry = await loadRegistry()
    const extra = registry.modules.map((m) => (m.name === 'poa' ? { ...m, skips: [...m.skips, 'poa/made_up'] } : m))
    expect(audit(extra).unlisted).toEqual(['poa/made_up'])
  })

  test('a key both handled and skipped fails the registry', () => {
    const both = defineModule({
      name: 'vs',
      entities: [],
      handlers: { 'vs/update_verifiable_service': async () => undefined },
      skips: ['vs/update_verifiable_service'],
      seedAfter: [],
      ticks: [],
    })
    expect(() => buildRegistry([both])).toThrow(/skipped by vs and handled by vs/)
  })

  test('every event of the table is delivered, so nothing is pending and every one has a handler', async () => {
    expect(PENDING_EVENTS).toEqual({})
    expect(pendingSkips('td')).toEqual([])
    const registry = await loadRegistry()
    for (const key of [
      'ac/credential_issuance',
      'ac/credential_presentation',
      'di/store_digest',
      'di/revoke_digest',
      'di/expire_digest',
      'di/expire_digest_skipped',
      'ds/close_epoch',
      'ds/pay_validator',
    ])
      expect({ key, handled: registry.handlers.has(key) }).toEqual({ key, handled: true })
  })

  test('the generated list equals the one derived from events.tsv', () => {
    expect(PENDING_EVENTS).toEqual(pendingEvents(rows))
  })

  test('events of milestone M1a are not pending and the placeholder row is not an event', () => {
    expect(PENDING_EVENTS.vs ?? []).not.toContain('vs/update_module_parameters')
    expect(Object.values(PENDING_EVENTS).flat()).not.toContain('xr/(none)')
  })

  test('the events of M2 are not pending', () => {
    const pending = Object.values(PENDING_EVENTS).flat()
    const m2 = rows.filter((r) => r.owner === 'M2' && r.module !== 'sdk').map((r) => `${r.module}/${r.type}`)
    expect(m2.length).toBeGreaterThan(0)
    for (const key of m2) expect(pending).not.toContain(key)
  })

  test('every M2 event of the table is skipped by its module until a unit handles it', async () => {
    const registry = await loadRegistry()
    const skipped = (key: string) => registry.skips.has(key) || registry.handlers.has(key)
    for (const r of rows.filter((x) => x.owner === 'M2' && x.module !== 'sdk'))
      expect(skipped(`${r.module}/${r.type}`)).toBe(true)
    expect(registry.skips.has('poa/hold_validator_record')).toBe(true)
    expect(registry.skips.has('poa/release_validator_record')).toBe(true)
  })

  test('the x/group, staking and slashing validator events have a handler or a skip', async () => {
    const registry = await loadRegistry()
    for (const key of ['staking/create_validator', 'staking/complete_unbonding', 'slashing/slash'])
      expect(registry.handler(key) !== undefined || registry.skips.has(key)).toBe(true)
  })

  test('the M2 todo list is empty', () => {
    expect(Object.values(M2_TODO).flat()).toEqual([])
  })

  test('the events of M3a are not pending', () => {
    const pending = Object.values(PENDING_EVENTS).flat()
    const m3a = rows
      .filter((r) => r.owner === 'M3a' && r.module !== 'sdk' && r.type !== '(none)')
      .map((r) => `${r.module}/${r.type}`)
    expect(m3a).toHaveLength(11)
    for (const key of m3a) expect(pending).not.toContain(key)
    for (const module of ['ec', 'cs', 'xr']) expect(PENDING_EVENTS[module]).toBeUndefined()
  })

  test('the events of M3b are not pending', () => {
    const pending = Object.values(PENDING_EVENTS).flat()
    const m3b = rows
      .filter((r) => r.owner === 'M3b' && r.module !== 'sdk' && r.type !== '(none)')
      .map((r) => `${r.module}/${r.type}`)
    expect([...new Set(m3b)].sort()).toEqual([
      'gf/accept_governance_framework_version',
      'gf/add_governance_framework_document',
      'gf/increase_active_governance_framework_version',
    ])
    for (const key of m3b) expect(pending).not.toContain(key)
  })

  test('every M3b event of the table is handled or skipped by its module', async () => {
    const registry = await loadRegistry()
    for (const r of rows.filter((x) => x.owner === 'M3b' && x.module !== 'sdk' && x.type !== '(none)')) {
      const key = `${r.module}/${r.type}`
      expect({ key, covered: registry.skips.has(key) || registry.handlers.has(key) }).toEqual({ key, covered: true })
    }
  })

  test('every M3b event of the table has a handler', async () => {
    const registry = await loadRegistry()
    const m3b = rows
      .filter((r) => r.owner === 'M3b' && r.module !== 'sdk' && r.type !== '(none)')
      .map((r) => `${r.module}/${r.type}`)
    for (const key of new Set(m3b)) expect({ key, handled: registry.handlers.has(key) }).toEqual({ key, handled: true })
  })

  test('every M3a event of the table is skipped by its module until a unit handles it', async () => {
    const registry = await loadRegistry()
    for (const r of rows.filter((x) => x.owner === 'M3a' && x.module !== 'sdk' && x.type !== '(none)')) {
      const key = `${r.module}/${r.type}`
      expect({ key, covered: registry.skips.has(key) || registry.handlers.has(key) }).toEqual({ key, covered: true })
    }
  })

  test('the M3a events of the table are either in the todo list or handled', async () => {
    const registry = await loadRegistry()
    const m3a = rows
      .filter((r) => r.owner === 'M3a' && r.module !== 'sdk' && r.type !== '(none)')
      .map((r) => `${r.module}/${r.type}`)
    const listed = Object.values(M3A_TODO).flat()
    const handled = m3a.filter((key) => registry.handlers.has(key))
    expect([...listed, ...handled].sort()).toEqual([...m3a].sort())
    expect(handled.filter((key) => listed.includes(key))).toEqual([])
    expect(m3aTodo('ec')).toEqual([])
    expect(m3aTodo('co')).toEqual([])
  })

  test('the M3a todo list is empty', () => {
    expect(Object.values(M3A_TODO).flat()).toEqual([])
  })

  test('VPR_MODULES is the module set of events.tsv without sdk', () => {
    expect([...VPR_MODULES].sort()).toEqual([...new Set(vprRows.map((r) => r.module))].sort())
  })

  test('the baseapp message event is sdk/message even when its module attribute names a VPR module', () => {
    const ev = chainEvent('message', { module: 'vs' }, { module: 'vs' })
    expect(dispatchKey(ev)).toBe('sdk/message')
  })

  test('every VPR module has a module folder', async () => {
    const registry = await loadRegistry()
    const names = new Set(registry.modules.map((m) => m.name))
    for (const name of VPR_MODULES) expect(names.has(name)).toBe(true)
  })
})
