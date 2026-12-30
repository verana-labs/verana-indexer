// biome-ignore-all lint/suspicious/noExplicitAny: the signer signs any document of the library
// did:webvh logs made by the library's own create and update functions, signed with Node keys

import { Buffer } from 'node:buffer'
import { createHash, createPublicKey, type KeyObject, sign as nodeSign, verify as nodeVerify } from 'node:crypto'
import {
  type CreateDIDOptions,
  createDID,
  type DIDLog,
  deactivateDID,
  prepareDataForSigning,
  type Signer,
  type UpdateDIDOptions,
  updateDID,
  type Verifier,
  type WitnessProofFileEntry,
} from 'didwebvh-ts'
import type { Json } from './json'
import { b58encode, createKey, didDocument, jcsOracle, type Key, mbEncode, signDocument } from './signer'
import type { World } from './world'

export const signerOf = (key: Key): Signer<any> => ({
  getVerificationMethodId: () => `did:key:${key.multibase}#${key.multibase}`,
  sign: async ({ document, proof }) => ({
    proofValue: mbEncode(nodeSign(null, await prepareDataForSigning(document, proof), key.privateKey)),
  }),
})

const SPKI = Buffer.from('302a300506032b6570032100', 'hex')
export const verifier: Verifier = {
  verify: async (signature, message, publicKey) => {
    const key: KeyObject = createPublicKey({ key: Buffer.concat([SPKI, publicKey]), format: 'der', type: 'spki' })
    return nodeVerify(null, message, key, signature)
  },
}

// whole seconds, `ago` seconds in the past: version times must increase and not lie ahead
const time = (ago: number) => new Date(Date.now() - ago * 1000).toISOString().replace(/\.\d{3}Z$/, 'Z')

export interface Webvh {
  did: string
  log: DIDLog
  updateKey: Key
  // the document key, the one a credential is signed with
  key: Key
  vm: string
}

export interface WebvhOptions {
  host: string
  services?: { fragment: string; path: string }[]
  extra?: Partial<CreateDIDOptions>
  updateKey?: Key
  key?: Key
}

export async function createWebvh(world: World, o: WebvhOptions): Promise<Webvh> {
  const updateKey = o.updateKey ?? createKey()
  const key = o.key ?? createKey()
  const doc = didDocument({
    did: '{DID}',
    keys: [{ fragment: 'key-1', key }],
    services: (o.services ?? []).map((s) => ({ fragment: s.fragment, endpoint: world.url(o.host, s.path) })),
  })
  const made = await createDID({
    address: `${o.host}:${world.port}`,
    signer: signerOf(updateKey),
    updateKeys: [updateKey.multibase],
    didDocument: doc as never,
    created: time(3600),
    verifier,
    ...o.extra,
  })
  return { did: made.did, log: made.log, updateKey, key, vm: `${made.did}#key-1` }
}

export async function update(w: Webvh, o: Partial<UpdateDIDOptions> & { signWith?: Key } = {}): Promise<Webvh> {
  const { signWith, ...options } = o
  const made = await updateDID({
    log: w.log,
    signer: signerOf(signWith ?? w.updateKey),
    updated: time(3600 - w.log.length * 60),
    verifier,
    ...options,
  })
  return { ...w, log: made.log, updateKey: signWith ?? w.updateKey }
}

export async function deactivate(w: Webvh): Promise<Webvh> {
  const made = await deactivateDID({ log: w.log, signer: signerOf(w.updateKey), verifier })
  return { ...w, log: made.log }
}

// base58btc multihash (sha2-256) of the JCS form, the entry hash of the method
const hashOf = (value: unknown): string =>
  b58encode(Buffer.concat([Buffer.from([0x12, 0x20]), createHash('sha256').update(jcsOracle(value)).digest()]))

async function signEntry(entry: Json, key: Key): Promise<Json> {
  const signer = signerOf(key)
  const proof = {
    type: 'DataIntegrityProof' as const,
    cryptosuite: 'eddsa-jcs-2022' as const,
    verificationMethod: signer.getVerificationMethodId(),
    created: entry.versionTime as string,
    proofPurpose: 'assertionMethod' as const,
  }
  const signed = await signer.sign({ document: entry as never, proof })
  return { ...entry, proof: [{ ...proof, ...signed }] }
}

// An entry that the library's functions cannot write, hashed and signed as the method says: the next one with other parameters
export async function appendEntry(w: Webvh, parameters: Json): Promise<Webvh> {
  const prev = w.log[w.log.length - 1]
  const entry: Json = { versionId: prev.versionId, versionTime: time(60), parameters, state: prev.state }
  entry.versionId = `${w.log.length + 1}-${hashOf(entry)}`
  return { ...w, log: [...w.log, (await signEntry(entry, w.updateKey)) as never] }
}

// A first entry with the given `method`
export async function genesisOfMethod(world: World, host: string, method: string): Promise<Webvh> {
  const updateKey = createKey()
  const key = createKey()
  const did = `did:webvh:{SCID}:${host}%3A${world.port}`
  const template: Json = {
    versionId: '{SCID}',
    versionTime: time(3600),
    parameters: { method, scid: '{SCID}', updateKeys: [updateKey.multibase] },
    state: didDocument({ did, keys: [{ fragment: 'key-1', key }] }),
  }
  const scid = hashOf(template)
  const entry = JSON.parse(JSON.stringify(template).replaceAll('{SCID}', scid)) as Json
  entry.versionId = `1-${hashOf(entry)}`
  const real = did.replace('{SCID}', scid)
  return { did: real, log: [(await signEntry(entry, updateKey)) as never], updateKey, key, vm: `${real}#key-1` }
}

export const lines = (log: readonly unknown[]): string => log.map((e) => JSON.stringify(e)).join('\n')

export const witness = () => {
  const key = createKey()
  return { key, id: `did:key:${key.multibase}` }
}

// The proof a witness publishes for one version
export function witnessProof(versionId: string, w: { key: Key; id: string }) {
  const signed = signDocument(
    { versionId },
    { key: w.key, verificationMethod: `${w.id}#${w.key.multibase}`, proofContext: false }
  )
  return signed.proof as Json
}

export const witnessFile = (
  entries: { versionId: string; witnesses: { key: Key; id: string }[] }[]
): WitnessProofFileEntry[] =>
  entries.map((e) => ({
    versionId: e.versionId,
    proof: e.witnesses.map((w) => witnessProof(e.versionId, w) as never),
  }))

export const publishLog = (world: World, host: string, log: readonly unknown[]) =>
  world.set(host, '/.well-known/did.jsonl', lines(log))

export const publishWitness = (world: World, host: string, file: unknown) =>
  world.set(host, '/.well-known/did-witness.json', JSON.stringify(file))

// Hand-made logs, hashed and signed as the method says, so that any rule of it can be broken

export interface Entry extends Json {
  versionId: string
  versionTime: string
  parameters: Json
  state: Json
  proof: Json[]
}

export interface EntryOptions {
  state?: Json
  time?: string
  // the keys that sign; the first update key of the log when absent
  by?: Key[]
  // proof options other than the usual ones
  options?: Json
}

export interface HandLog {
  entries: Entry[]
  scid: string
  did: string
  key: Key
}

export const METHOD = 'did:webvh:1.0'

export function proofOf(document: Json, key: Key, options: Json = {}): Json {
  const config: Json = {
    type: 'DataIntegrityProof',
    cryptosuite: 'eddsa-jcs-2022',
    verificationMethod: `did:key:${key.multibase}#${key.multibase}`,
    proofPurpose: 'assertionMethod',
    ...options,
  }
  const data = Buffer.concat([config, document].map((v) => createHash('sha256').update(jcsOracle(v), 'utf8').digest()))
  return { ...config, proofValue: mbEncode(nodeSign(null, data, key.privateKey)) }
}

export const keyHash = (multibase: string): string =>
  b58encode(Buffer.concat([Buffer.from([0x12, 0x20]), createHash('sha256').update(multibase).digest()]))

function sealed(n: number, linked: Json, o: EntryOptions, key: Key): Entry {
  const entry = { ...linked, versionId: `${n}-${hashOf(linked)}` }
  return { ...entry, proof: (o.by ?? [key]).map((k) => proofOf(entry, k, o.options)) } as unknown as Entry
}

// `parameters` override the usual ones of a first entry; a value of undefined leaves a parameter out
export function firstEntry(parameters: Json = {}, o: EntryOptions & { key?: Key; host?: string } = {}): HandLog {
  const key = o.key ?? createKey()
  const template = JSON.parse(
    JSON.stringify({
      versionId: '{SCID}',
      versionTime: o.time ?? '2020-01-01T00:00:00Z',
      parameters: { method: METHOD, scid: '{SCID}', updateKeys: [key.multibase], ...parameters },
      state: o.state ?? { id: `did:webvh:{SCID}:${o.host ?? 'a.example'}` },
    })
  )
  const scid = hashOf(template)
  const linked = JSON.parse(JSON.stringify(template).replaceAll('{SCID}', scid)) as Json
  const entry = sealed(1, linked, o, key)
  return { entries: [entry], scid, did: String((entry.state as Json).id), key }
}

export function nextEntry(log: HandLog, parameters: Json = {}, o: EntryOptions = {}): HandLog {
  const prev = log.entries[log.entries.length - 1]
  const n = log.entries.length + 1
  const linked = JSON.parse(
    JSON.stringify({
      versionId: prev.versionId,
      versionTime: o.time ?? new Date(Date.UTC(2020, 0, 1) + n * 1000).toISOString(),
      parameters,
      state: o.state ?? prev.state,
    })
  ) as Json
  return { ...log, entries: [...log.entries, sealed(n, linked, o, log.key)] }
}
