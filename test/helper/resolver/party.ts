import type { Json } from './json'
import { createKey, didDocument, type Key, vp, vtc, vtjsc } from './signer'
import type { World } from './world'

export interface Party {
  host: string
  did: string
  key: Key
  vm: string
}

// a DID on a host of the test world with its own key
export function party(world: World, host: string, seed = host): Party {
  const did = world.did(host)
  return { host, did, key: createKey('ed25519', seed), vm: `${did}#key-1` }
}

export const sign = (p: Party) => ({ key: p.key, verificationMethod: p.vm })

export interface VpEntry {
  fragment: string
  path: string
  credentials: unknown[]
  // sign the presentation with another party's key
  signer?: Party
}

// Publishes the DID Document of `p` with Linked VP entries and the presentations they point at
export function publishParty(
  world: World,
  p: Party,
  entries: VpEntry[],
  extra: { services?: { fragment: string; type?: string; endpoint: string }[] } = {}
): Json {
  const doc = didDocument({
    did: p.did,
    keys: [{ fragment: 'key-1', key: p.key }],
    services: [
      ...entries.map((e) => ({ fragment: e.fragment, endpoint: world.url(p.host, e.path) })),
      ...(extra.services ?? []),
    ],
  })
  world.setDid(p.host, doc)
  for (const e of entries) {
    world.set(p.host, e.path, vp({ holder: p.did, credentials: e.credentials, sign: sign(e.signer ?? p) }))
  }
  return doc
}

export function selfVtc(
  world: World,
  p: Party,
  o: { id?: string; schemaUrl: string; claims?: Json; validUntil?: string }
): Json {
  return vtc({
    id: o.id ?? `urn:uuid:${p.host}-1`,
    issuer: p.did,
    schemaUrl: o.schemaUrl,
    claims: o.claims ?? { name: p.host },
    validUntil: o.validUntil,
    sign: sign(p),
  })
}

export function publishVtjsc(
  world: World,
  eco: Party,
  path: string,
  o: { vprRef?: string; digestSri?: string } = {}
): string {
  const url = world.url(eco.host, path)
  world.set(
    eco.host,
    path,
    vtjsc({
      id: url,
      issuer: eco.did,
      vprRef: o.vprRef ?? 'vpr:verana:vna-test:cs:1',
      digestSri: o.digestSri ?? 'sha384-AAAA',
      sign: sign(eco),
    })
  )
  return url
}
