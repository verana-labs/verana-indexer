import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { JsonError } from '../../src/core/encode/jcs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { resolveVprId } from '../../src/core/genesis/vpr_id'
import { genesisJsonSchema } from '../../src/modules/cs/json_schema'
import { M3A_DIR } from '../helper/recordings'

// The m3a recording holds the strings the node stored for every form the scenarios sent
const dir = M3A_DIR

const CREATE = '/verana.cs.v1.MsgCreateCredentialSchema'

interface Seen {
  vprId: string
  id: number
  input: string
  stored: string
}

async function scan(file: string): Promise<{ accepted: Seen[]; refused: { input: string; log: string }[] }> {
  const source = new RecordingSource(file)
  const header = await source.header()
  const vprId = resolveVprId(header.genesis.app_state, header.chain_id)
  const codecs = createCodecs()
  const accepted: Seen[] = []
  const refused: { input: string; log: string }[] = []
  for await (const raw of source.scan()) {
    const block = decodeBlock(raw, header.chain_id, codecs)
    const results = (raw.block_results as { txs_results: { log?: string }[] | null }).txs_results ?? []
    block.txs.forEach((tx, i) => {
      // created by a group proposal: the event carries the message as proto JSON
      for (const ev of tx.events) {
        if (ev.type !== 'create_credential_schema' || ev.attrs.msg === undefined || tx.code !== 0) continue
        const input = (JSON.parse(ev.attrs.msg) as { json_schema?: string }).json_schema
        if (input !== undefined)
          accepted.push({
            vprId,
            id: Number(ev.attrs.schema_id),
            input,
            stored: ev.attrs.json_schema,
          })
      }
      tx.messages.forEach((m, index) => {
        if (m.typeUrl !== CREATE) return
        const input = (m.value as { jsonSchema: string }).jsonSchema
        if (tx.code !== 0) {
          refused.push({ input, log: results[i]?.log ?? '' })
          return
        }
        const ev = tx.events.find((e) => e.type === 'create_credential_schema' && e.msgIndex === index)
        if (ev)
          accepted.push({
            vprId,
            id: Number(ev.attrs.schema_id),
            input,
            stored: ev.attrs.json_schema,
          })
      })
    })
  }
  return { accepted, refused }
}

describe('JCS against the m3a recording', () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))

  test('the transform of every message schema is the string of its create event', async () => {
    let count = 0
    for (const file of files) {
      const { accepted } = await scan(file)
      for (const v of accepted) {
        expect({ id: v.id, got: genesisJsonSchema(v.input, v.vprId, v.id) }).toEqual({ id: v.id, got: v.stored })
        count++
      }
    }
    expect(count).toBeGreaterThanOrEqual(39)
  })

  test('the forms the node refused at the JSON level are refused', async () => {
    let count = 0
    for (const file of files) {
      const { refused } = await scan(file)
      for (const r of refused) {
        if (!/json schema (nests|number|has)|invalid JSON format/.test(r.log)) continue
        expect(() => genesisJsonSchema(r.input, 'c', 1)).toThrow(JsonError)
        count++
      }
    }
    expect(count).toBeGreaterThanOrEqual(8)
  })

  test('the exported genesis holds the node strings, which the transform leaves as they are', () => {
    const file = path.join(dir, 'export-917.json')
    const doc = JSON.parse(readFileSync(file, 'utf8')) as {
      chain_id: string
      app_state: { cs: { credential_schemas: { id: string | number; json_schema: string }[] } }
    }
    const schemas = doc.app_state.cs.credential_schemas
    expect(schemas.length).toBeGreaterThan(0)
    for (const s of schemas) expect(genesisJsonSchema(s.json_schema, doc.chain_id, s.id)).toBe(s.json_schema)
  })
})
