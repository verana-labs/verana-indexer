import { Buffer } from 'node:buffer'
import fs from 'node:fs'
import path from 'node:path'
import { createCodecs } from '../../src/core/decode/codecs'
import type { DecodedMsg } from '../../src/core/types'
import { LEGACY_DEC_FIELDS } from '../../src/gen/legacy_dec_fields'
import { RECORDING_SETS } from '../helper/recordings'
import { replay } from './helpers'
import { readRecordingSet } from './recording_set'

const DEC18 = /^-?[0-9]+\.[0-9]{18}$/
const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')
const fixture = JSON.parse(fs.readFileSync(path.join(fixtures, 'u18', 'messages.json'), 'utf8')) as {
  messages: { height: number; typeUrl: string; value: string }[]
  rest: Record<string, Record<string, string>>
}
const rest = fixture
const codecs = createCodecs()

const LISTED = [
  '/verana.td.v1.MsgUpdateParams',
  '/verana.td.v1.MsgSlashTrustDeposit',
  '/verana.ds.v1.MsgUpdateParams',
  '/verana.ac.v1.MsgValidateOnboarding',
  '/verana.ac.v1.MsgSlashParticipationTrustDeposit',
]

const camel = (k: string) => k.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase())

// every value at `p` (path syntax of the table) of a message
function valuesAt(value: unknown, p: string): unknown[] {
  let nodes: unknown[] = [value]
  for (const seg of p.replace(/:bytes$/, '').split('.')) {
    const key = seg.replace(/\[\]$/, '')
    nodes = nodes.flatMap((n) => {
      const next = (n as Record<string, unknown> | null)?.[key]
      return next === undefined ? [] : Array.isArray(next) ? next : [next]
    })
  }
  return nodes
}

function* messages(list: DecodedMsg[]): Generator<DecodedMsg> {
  for (const m of list) {
    yield m
    yield* messages(m.inner ?? [])
  }
}

async function check(file: string) {
  const { blocks } = await replay(file)
  const seen = new Map<string, number>()
  const params: Record<string, Record<string, unknown>> = {}
  const types = new Set<string>()
  for (const m of messages(blocks.flatMap((b) => b.txs.flatMap((t) => t.messages)))) {
    types.add(m.typeUrl)
    const paths = LEGACY_DEC_FIELDS[m.typeUrl.slice(1)]
    if (!paths) continue
    for (const p of paths) {
      for (const v of valuesAt(m.value, p)) {
        expect(v).toMatch(DEC18)
        seen.set(m.typeUrl, (seen.get(m.typeUrl) ?? 0) + 1)
      }
    }
    const mod = m.typeUrl.match(/^\/verana\.(td|ds)\.v1\.MsgUpdateParams$/)?.[1]
    // a message with a field mask names the keys it sets; its decay rate is the pending one, not the rate in force
    if (mod) {
      const { params: p, keys } = m.value as { params: Record<string, unknown>; keys?: string[] }
      const named = keys?.length ? keys.map(camel).filter((k) => k !== 'tuDecayRate') : Object.keys(p)
      params[mod] = Object.fromEntries(named.map((k) => [k, p[k]]))
    }
  }
  return { seen, params, types }
}

describe('decoded decimals of the recordings (L90-100)', () => {
  it.each([
    'slice.jsonl.gz',
    'slice2.jsonl.gz',
  ])('every rendered decimal of %s has 18 fractional digits', async (name) => {
    const { seen } = await check(path.join(fixtures, 'u2', name))
    if (name === 'slice.jsonl.gz') expect(seen.size).toBeGreaterThan(0)
  })

  it('the recorded td and ds MsgUpdateParams equal the params of the node export (REST rendering)', () => {
    for (const mod of ['td', 'ds']) {
      const m = fixture.messages.find((f) => f.typeUrl === `/verana.${mod}.v1.MsgUpdateParams`)
      const { value } = codecs.decode({
        typeUrl: m?.typeUrl as string,
        value: Buffer.from(m?.value as string, 'base64'),
      })
      const params = (value as { params: Record<string, unknown> }).params
      for (const [key, want] of Object.entries(rest.rest[mod])) expect(params[camel(key)]).toBe(want)
    }
  })

  it('every recorded message with a decimal renders it with 18 fractional digits', () => {
    for (const f of fixture.messages) {
      const { value } = codecs.decode({ typeUrl: f.typeUrl, value: Buffer.from(f.value, 'base64') })
      const paths = LEGACY_DEC_FIELDS[f.typeUrl.slice(1)]
      expect(paths.length).toBeGreaterThan(0)
      for (const p of paths) {
        const vs = valuesAt(value, p)
        for (const v of vs) expect(v).toMatch(DEC18)
      }
    }
  })

  it.each(
    RECORDING_SETS
  )('every rendered decimal of both full recordings has 18 fractional digits, td and ds params equal the node export (%s)', async (name, dir) => {
    const set = await readRecordingSet(dir)
    const exported = (
      JSON.parse(fs.readFileSync(set.exportFile, 'utf8')) as {
        app_state: Record<string, { params: Record<string, unknown> }>
      }
    ).app_state
    const found = new Map<string, number>()
    const decoded = new Set<string>()
    for (const file of [set.seg1.file, set.seg2.file]) {
      const { seen, params, types } = await check(file)
      for (const t of types) decoded.add(t)
      for (const [k, n] of seen) found.set(k, (found.get(k) ?? 0) + n)
      for (const mod of Object.keys(params)) {
        for (const key of Object.keys(rest.rest[mod]))
          if (camel(key) in params[mod])
            expect([mod, key, params[mod][camel(key)]]).toEqual([mod, key, exported[mod].params[key]])
      }
    }
    // a listed type the recording carries (decoded at any depth, or the action of a successful top-level message)
    // has decimals in what is decoded
    const acted = [set.seg1, set.seg2].flatMap((x) => [...x.actionHeights.keys()])
    const present = LISTED.filter((t) => decoded.has(t) || acted.includes(t))
    // the m3a, m3b and m4 scenarios send no message of a listed type
    if (name !== 'm3a' && name !== 'm3b' && name !== 'm4') expect(present.length).toBeGreaterThan(0)
    for (const t of present) expect([t, found.get(t) ?? 0]).not.toEqual([t, 0])
  })
})
