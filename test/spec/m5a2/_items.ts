// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The accreditation and participation items of the generic methods, and the check of an item against the model
import type { Item } from './_model'

export const M5_TYPES = ['TRUST_DEPOSIT', 'PARTICIPATION_TRUST_DEPOSIT', 'ECOSYSTEM_BAR', 'EPOCH']

// The items this milestone writes: its four entity types
// The EPOCH items of the ds events are the payout items of the distribution tests
export const isM5Api = (i: any): boolean => M5_TYPES.includes(i.entity_type) && i.event?.module !== 'ds'
export const isM5Model = (i: Item): boolean => M5_TYPES.includes(i.entity_type)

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
  'fiat_value',
  'barred',
  'starts',
  'ends',
  'payout_status',
  'last_slashed',
  'last_repaid',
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

// Fields a derived name stands for on other entities but that these entities store
const STORED: Record<string, string[]> = {
  TRUST_DEPOSIT: ['corporation_id'],
  ECOSYSTEM_BAR: ['corporation_id', 'ecosystem_id'],
}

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
    expect(FORBIDDEN_IN_CHANGES.filter((f) => !(STORED[got.entity_type] ?? []).includes(f))).not.toContain(name)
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
