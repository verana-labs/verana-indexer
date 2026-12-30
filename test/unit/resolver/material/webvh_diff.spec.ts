// biome-ignore-all lint/suspicious/noExplicitAny: hostile edits of log entries
// Second opinion: the same verdict and document as `didwebvh-ts`, on logs that its functions made
import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import { type DIDLog, deriveNextKeyHash, resolveDIDFromLog, type WitnessProofFileEntry } from 'didwebvh-ts'
import { verifyLog, witnessed } from '../../../../src/resolver/material/webvh_log'
import { createKey } from '../../../helper/resolver/signer'
import {
  createWebvh,
  deactivate,
  lines,
  update,
  verifier,
  type Webvh,
  witness,
  witnessFile,
} from '../../../helper/resolver/webvh'
import type { World } from '../../../helper/resolver/world'

const world = { port: 8443, url: (host: string, path: string) => `https://${host}:8443${path}` } as World
const made = (extra: Parameters<typeof createWebvh>[1]['extra'] = {}) =>
  createWebvh(world, { host: 'a.example', extra })

async function ours(log: DIDLog, proofs: WitnessProofFileEntry[]) {
  const v = await verifyLog(Buffer.from(lines(log)))
  if (!v) return null
  if (v.witnessing && !(await witnessed(v.witnessing, Buffer.from(JSON.stringify(proofs))))) return null
  return v.document
}

async function theirs(log: DIDLog, proofs: WitnessProofFileEntry[]) {
  try {
    const r = await resolveDIDFromLog(log, { verifier, witnessProofs: proofs })
    if (r.didResolutionMetadata.error || r.didDocumentMetadata.deactivated) return null
    // the library adds the implicit services, which the published document does not hold
    const published = new Set((log[log.length - 1].state.service ?? []).map((s) => s.id))
    const service = (r.didDocument?.service ?? []).filter((s) => published.has(s.id))
    const { service: _service, ...rest } = r.didDocument as Record<string, unknown>
    return log[log.length - 1].state.service === undefined ? rest : { ...rest, service }
  } catch {
    return null
  }
}

interface Sample {
  log: DIDLog
  proofs: WitnessProofFileEntry[]
}

const plain = (w: Webvh): Sample => ({ log: w.log, proofs: [] })
const approvals = (w: Webvh, by: ReturnType<typeof witness>[], entries: number[]) =>
  witnessFile(entries.map((n) => ({ versionId: w.log[n - 1].versionId, witnesses: by })))

const SAMPLES: [string, () => Promise<Sample>][] = [
  ['plain', async () => plain(await update(await made()))],
  [
    'rotated keys',
    async () => {
      const next = createKey()
      const w = await update(await made(), { updateKeys: [next.multibase] })
      return plain(await update({ ...w, updateKey: next }))
    },
  ],
  [
    'pre-rotation on and off',
    async () => {
      const [b, c] = [createKey(), createKey()]
      let w = await made({ nextKeyHashes: [await deriveNextKeyHash(b.multibase)] })
      w = await update(w, {
        signWith: b,
        updateKeys: [b.multibase],
        nextKeyHashes: [await deriveNextKeyHash(c.multibase)],
      })
      w = await update(w, { signWith: c, updateKeys: [c.multibase], nextKeyHashes: [] })
      return plain(await update(w))
    },
  ],
  [
    'witnesses on',
    async () => {
      const ws = [witness(), witness()]
      const w = await made({ witness: { threshold: 2, witnesses: ws.map(({ id }) => ({ id })) } })
      return { log: w.log, proofs: approvals(w, ws, [1]) }
    },
  ],
  [
    'witnesses replaced and off',
    async () => {
      const [a, b] = [witness(), witness()]
      let w = await made({ witness: { threshold: 1, witnesses: [{ id: a.id }] } })
      const first = approvals(w, [a], [1])
      const none = { witnessProofs: first, witness: { threshold: 1, witnesses: [{ id: b.id }] } }
      w = await update(w, none)
      const second = [...first, ...approvals(w, [a], [2])]
      w = await update(w, { witnessProofs: second, witness: {} })
      return { log: w.log, proofs: [...approvals(w, [a], [2]), ...approvals(w, [b], [3])] }
    },
  ],
  [
    'rename',
    async () => {
      const w = await made({ portable: true })
      const state = w.log[0].state
      const id = w.did.replace('a.example', 'b.example')
      const didDocument = { ...state, id, alsoKnownAs: [w.did] }
      return plain(await update(w, { address: 'b.example:8443', didDocument: didDocument as never }))
    },
  ],
  ['deactivated', async () => plain(await deactivate(await made()))],
]

// one change that breaks the log or its approvals
const corrupted = ({ log, proofs }: Sample): Sample => {
  if (proofs.length > 0) return { log, proofs: proofs.slice(1) }
  const last = log[log.length - 1] as any
  return { log: [...log.slice(0, -1), { ...last, state: { ...last.state, extra: 1 } }], proofs }
}

describe('the verdict of didwebvh-ts', () => {
  test.each(SAMPLES)('%s', async (name, make) => {
    const sample = await make()
    for (const [s, good] of [
      [sample, name !== 'deactivated'],
      [corrupted(sample), false],
    ] as const) {
      const mine = await ours(s.log, s.proofs)
      expect(mine !== null).toBe(good)
      expect(mine).toEqual(await theirs(s.log, s.proofs))
    }
  })
})
