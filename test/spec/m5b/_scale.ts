// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of genesis files
// The synthetic recording of the scale test: the second-segment genesis of the m5a2 recording with 10,000 entries under
// one corporation and holder entries of another one below them, then real blocks renumbered behind it: the submission
// of the proposal that excludes the corporation, its execution, then the same two for the proposal that lifts it.
import { readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { DATASETS } from './_recording'

export const SOURCE = DATASETS.find((d) => d.name === 'm5a2')
export const TARGET = 10_000
const PER_KEY = 6
export const HOLDERS = 300
const HOLDER_PER_KEY = 8

export interface Built {
  file: string
  corp: string
  holderCorp: string
  heights: [number, number, number]
  entries: number
}

// A genesis with TARGET entries under one corporation and HOLDERS holder entries of another one, validated by them
export function build(dir: string): Built {
  const [seg1, seg2] = (SOURCE as { files: string[] }).files
  const read = (f: string) => gunzipSync(readFileSync(f)).toString('utf8').split('\n').filter(Boolean)
  const l1 = read(seg1)
  const l2 = read(seg2)
  const header = JSON.parse(l2[0])
  const app = header.genesis.app_state

  const C = '27'
  const D = '14'
  const nextVs = Number(app.vs.next_verifiable_service_id)
  const nextAc = Number(app.ac.next_accreditation_id)
  const vsTemplate = app.vs.verifiable_services[10]
  const acTemplate = app.ac.accreditations.find((a: any) => a.id === '6')
  const schemas = app.cs.credential_schemas.slice(0, 8)
  const root = (s: any) => String(s.root_accreditation_ids[0])
  const per = Math.ceil(TARGET / (schemas.length * PER_KEY))

  let vsId = nextVs
  let acId = nextAc
  const newVs = (corp: string) => {
    const id = String(vsId++)
    app.vs.verifiable_services.push({ ...vsTemplate, id, corporation_id: corp, vid: `did:example:scale-${id}` })
    return id
  }
  const ptd = (vs: string, schema: string, role: string, ids: string[]) =>
    app.td.participation_trust_deposits.push({
      vs_id: vs,
      schema_id: schema,
      role,
      tu: '0.000000100000000000',
      fiat_cost: '0.000010000000000000',
      unrepaid_slash: '0.000000000000000000',
      unrepaid_fiat: '0.000000000000000000',
      slash_count: 0,
      excluded: false,
      accreditation_ids: ids,
    })
  const entry = (schema: string, role: string, vs: string, validator: string) => {
    const id = String(acId++)
    app.ac.accreditations.push({
      ...acTemplate,
      id,
      schema_id: schema,
      role,
      vs_id: vs,
      validator_accreditation_id: validator,
      effective_until: null,
    })
    return id
  }

  const issuers: { id: string; schema: string }[] = []
  for (let i = 0; i < per; i++) {
    const vs = newVs(C)
    for (const s of schemas) {
      const ids: string[] = []
      for (let k = 0; k < PER_KEY; k++) {
        const id = entry(s.id, 'ISSUER', vs, root(s))
        ids.push(id)
        issuers.push({ id, schema: s.id })
      }
      ptd(vs, s.id, 'ISSUER', ids)
    }
  }
  const s0 = schemas[0]
  const own = issuers.filter((x) => x.schema === s0.id)
  for (let i = 0; i < Math.ceil(HOLDERS / HOLDER_PER_KEY); i++) {
    const vs = newVs(D)
    const ids: string[] = []
    for (let k = 0; k < HOLDER_PER_KEY && i * HOLDER_PER_KEY + k < HOLDERS; k++)
      ids.push(entry(s0.id, 'HOLDER', vs, own[(i * HOLDER_PER_KEY + k) % own.length].id))
    ptd(vs, s0.id, 'HOLDER', ids)
  }
  app.vs.next_verifiable_service_id = String(vsId)
  app.ac.next_accreditation_id = String(acId)
  for (const t of app.td.trust_deposits) if (t.corporation_id === C) t.excluded = false

  // the blocks: the first block of the genesis, each proposal is submitted in a block of its own before the block that runs it
  const first = JSON.parse(l2[1])
  const find = (lines: string[], h: number) =>
    JSON.parse(lines.find((l) => l.startsWith(`{"kind":"block","height":${h},`)) as string)
  const submit = find(l1, 1371)
  const exclude = find(l1, 1383)
  const submitLift = find(l2, 1445)
  const lift = find(l2, 1457)
  const h0 = Number(header.initial_height)
  const t0 = Date.parse(first.block.block.header.time)
  const place = (b: any, h: number, ms: number) => {
    b.height = h
    b.block.block.header.height = String(h)
    b.block_results.height = String(h)
    b.block.block.header.chain_id = first.block.block.header.chain_id
    b.block.block.header.time = new Date(t0 + ms).toISOString().replace('Z', '123456Z')
    return b
  }
  const blocks = [
    first,
    place(submit, h0 + 1, 1000),
    place(exclude, h0 + 2, 2000),
    place(submitLift, h0 + 3, 3000),
    place(lift, h0 + 4, 4000),
  ]
  const file = path.join(dir, 'scale.jsonl.gz')
  writeFileSync(file, gzipSync([JSON.stringify(header), ...blocks.map((b) => JSON.stringify(b))].join('\n')))
  return { file, corp: C, holderCorp: D, heights: [h0, h0 + 2, h0 + 4], entries: issuers.length }
}

// The second-segment genesis of the m5a2 recording with equal deposits: corporations in three groups of equal `tu`
// (one of them 0), participation deposits of two equal values, then the first block
export function buildTies(dir: string): string {
  const [, seg2] = (SOURCE as { files: string[] }).files
  const lines = gunzipSync(readFileSync(seg2)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  const app = header.genesis.app_state
  const values = ['0.000001000000000000', '0.000002000000000000', '0.000000000000000000']
  app.td.trust_deposits.forEach((t: any, i: number) => {
    t.tu = values[i % 3]
    t.excluded = false
  })
  app.td.participation_trust_deposits.forEach((p: any, i: number) => {
    p.tu = i % 3 === 0 ? '0.000001500000000000' : '0.000000500000000000'
  })
  const file = path.join(dir, 'ties.jsonl.gz')
  writeFileSync(file, gzipSync([JSON.stringify(header), lines[1]].join('\n')))
  return file
}
