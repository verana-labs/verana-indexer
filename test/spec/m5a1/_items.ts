// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The accreditation and participation items of the generic methods, and the check of an item against the model
import type { Item } from './_model'

export const M5_TYPES = ['ACCREDITATION', 'PARTICIPATION_TRUST_DEPOSIT']

// The items and events this milestone adds: its two entity types, the schema root lists, and the resolver trigger
// Ledger events (mints, slashes, repay, exclusions) have their own items since M5a2 and are checked there
export const LEDGER_TYPES = [
  'mint_trust_units',
  'repay_slash',
  'slash_trust_deposit',
  'slash_participation_trust_deposit',
  'set_participation_exclusion',
  'set_corporation_exclusion',
]
export const isM5Api = (i: any): boolean =>
  !LEDGER_TYPES.includes(i.event?.type) &&
  (M5_TYPES.includes(i.entity_type) ||
    (i.entity_type === 'CREDENTIAL_SCHEMA' && i.event?.module === 'ac') ||
    (i.entity_type === 'VERIFIABLE_SERVICE' && i.event?.type === 'trigger_resolver'))
export const isM5Model = (i: Item): boolean =>
  M5_TYPES.includes(i.entity_type) ||
  (i.entity_type === 'CREDENTIAL_SCHEMA' && i.module === 'ac') ||
  (i.entity_type === 'VERIFIABLE_SERVICE' && i.type === 'trigger_resolver')

export const apiKey = (i: any): string =>
  [
    i.origin,
    i.height,
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.event ? `${i.event.module}/${i.event.type}` : '-',
  ].join('|')
export const modelKey = (i: Item): string =>
  [
    i.origin,
    String(i.height),
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.type ? `${i.module}/${i.type}` : '-',
  ].join('|')

// Keys the changes of an item never hold: derived joins and fields of later milestones
export const FORBIDDEN_IN_CHANGES = [
  'vid',
  'corporation_id',
  'ecosystem_id',
  'validator_vs_id',
  'validator_corporation_id',
  'adjusted',
  'participation',
  'accreditation_state',
  'active',
  'creation_path',
]

// The API item against the model item: same changes (stored fields and marker), `previous` where the model states it,
// `modified` equal to the block time when present, the message name and the origin
export function expectItemLike(got: any, m: Item, where: string, extraOptional: string[] = []): void {
  for (const [name, v] of Object.entries(m.changes)) {
    if (!(name in got.changes)) {
      expect({ where, name, optional: [...m.optional, ...extraOptional].includes(name) }).toEqual({
        where,
        name,
        optional: true,
      })
      continue
    }
    if (name !== 'id') expect({ where, name, v: got.changes[name] }).toEqual({ where, name, v })
  }
  for (const name of Object.keys(got.changes)) {
    expect({ where, name, ok: name in m.changes || [...m.optional, ...extraOptional].includes(name) }).toEqual({
      where,
      name,
      ok: true,
    })
    expect(FORBIDDEN_IN_CHANGES).not.toContain(name)
  }
  if ('modified' in got.changes) expect(got.changes.modified).toBe(got.time)
  if (m.previous)
    for (const [name, v] of Object.entries(m.previous))
      expect({ where, name, v: got.previous[name] }).toEqual({ where, name, v })
  expect({ where, origin: got.origin, proposal: got.proposal_id }).toEqual({
    where,
    origin: m.origin,
    proposal: m.proposal_id,
  })
  expect({ where, msg: got.msg ?? null }).toEqual({ where, msg: m.msg })
  expect(got.time).toBe(m.time)
}

// Items of one entity from the API in id order against the model's, each in full. Items a genesis seeds
// at one height come in no stated order, so compared as sets.
export function expectItemsLike(api: any[], model: Item[], where: string): void {
  const a = [...api].sort((x, y) => (BigInt(x.id) < BigInt(y.id) ? -1 : 1))
  expect(a.map(apiKey)).toEqual(model.map(modelKey))
  for (const [i, m] of model.entries()) expectItemLike(a[i], m, `${where}#${i}`)
}
