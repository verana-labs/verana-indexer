import { Buffer } from 'node:buffer'
import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { select } from '../../src/api/verifiable-trust/selection'
import type { SelectionReads, VtView } from '../../src/api/verifiable-trust/types'
// The change stream over the states of the M8 spec suite: a StreamView of a test point, the selection of the pairs
// and the envelopes a subscription receives at a block
import { createResolver } from '../../src/resolver/eval'
import { compareIds, signedAt } from '../../src/resolver/eval/util'
import { SELF_PRESENTATION } from '../../src/resolver/presented_index'
import type { StatMembers, StreamReads, StreamView } from '../../src/resolver/stream'
import { expandRecord, pairsOfCorporation, pairsOfEntry, recordBlock, renderEnvelope } from '../../src/resolver/stream'
import type { BlockInput, EvalPoint, Selector, State, SubscriptionSpec } from '../spec/m8/_contract'
import { modelDigest } from '../spec/m8/_world'
import { contextOf, readerOf, storedVtjsc } from './m8_seams'

const ids = (list: string[]): string[] => [...new Set(list)].sort(compareIds)
const b64 = (s: string): string => Buffer.from(s, 'utf8').toString('base64')

function readsOf(p: EvalPoint, before: EvalPoint | null): StreamReads {
  const s: State = p.state
  const H = p.height
  const ecosystemsOf = (vs: string) => s.ecosystems.filter((e) => e.vsId === vs)
  const schemasOf = (ecoIds: string[]) => s.schemas.filter((x) => ecoIds.includes(x.ecosystemId))
  const ownerOf = (vs: string) => s.services.find((x) => x.id === vs)?.corporationId ?? null
  const accreditationsOf = (vs: string) =>
    s.accreditations.filter((a) => a.vsId === vs).sort((a, b) => compareIds(a.id, b.id))

  return {
    verificationMethods: async (did) => {
      const e = s.evaluations.find((v) => v.did === did)
      return [...(e?.keys ?? []), ...(e?.otherKeys ?? [])].map((k) => ({
        id: k,
        digestSri: modelDigest(k),
        ...(e?.keyDates?.[k] ?? {}),
      }))
    },
    entriesOfCorporation: async (c) => ids(s.services.filter((x) => x.corporationId === c).map((x) => x.id)),
    vidsOf: async (vs) => [
      ...new Set(
        (s.services.find((x) => x.id === vs)?.vids ?? []).filter((v) => v.acquiredHeight <= H).map((v) => v.vid)
      ),
    ],
    corporationVsId: async (c) => s.corporations.find((x) => x.id === c)?.vsId ?? null,
    accreditationVs: async (id) => s.accreditations.find((a) => a.id === id)?.vsId ?? null,
    corporation: async (c, deposit) => {
      const x = s.corporations.find((v) => v.id === c)
      if (!x) return null
      if (deposit) return x.deposit ? { tu: x.deposit.tu, fiatCost: x.deposit.fiatCost } : null
      return {
        vsId: x.vsId,
        sponsorCorporationId: x.sponsorCorporationId,
        activeVersion: x.activeVersion,
        acceptedNgfVersion: x.acceptedNgfVersion,
        governanceFramework: x.governanceFramework,
        acceptances: s.acceptances
          .filter((a) => a.corporationId === c)
          .map((a) => ({ ecosystemId: a.ecosystemId, version: a.acceptedVersion }))
          .sort((a, b) => compareIds(a.ecosystemId, b.ecosystemId)),
        deposit: x.deposit
          ? {
              unrepaidSlash: x.deposit.unrepaidSlash,
              slashCount: x.deposit.slashCount,
              excluded: x.deposit.excluded,
            }
          : null,
      }
    },
    accreditations: async (vs, deposit) =>
      deposit
        ? s.participations
            .filter((x) => x.vsId === vs)
            .map((x) => ({ schemaId: x.schemaId, role: x.role, tu: x.tu, fiatCost: x.fiatCost }))
        : {
            entries: accreditationsOf(vs).map((a) => ({
              id: a.id,
              schemaId: a.schemaId,
              role: a.role,
              validatorAccreditationId: a.validatorAccreditationId,
              onboardingState: a.onboardingState,
              effectiveFrom: a.effectiveFrom,
              effectiveUntil: a.effectiveUntil,
              accreditationState: a.accreditationState,
              recognized: a.recognized,
              excludedAbove: a.excludedAbove,
              renewalPending: a.renewalPending,
              deleted: a.deleted,
            })),
            participations: s.participations
              .filter((x) => x.vsId === vs)
              .map((x) => ({
                schemaId: x.schemaId,
                role: x.role,
                unrepaidSlash: x.unrepaidSlash,
                slashCount: x.slashCount,
                excluded: x.excluded,
                live: true,
              })),
          },
    descendants: async (vsIds, corporationIds) => {
      const roots = new Set(
        s.accreditations
          .filter((a) => vsIds.includes(a.vsId) || corporationIds.includes(ownerOf(a.vsId) ?? ''))
          .map((a) => a.id)
      )
      const below = new Set<string>()
      for (let grew = true; grew; ) {
        grew = false
        for (const a of s.accreditations) {
          if (a.validatorAccreditationId === null || below.has(a.id)) continue
          if (roots.has(a.validatorAccreditationId) || below.has(a.validatorAccreditationId)) {
            below.add(a.id)
            grew = true
          }
        }
      }
      return ids(s.accreditations.filter((a) => below.has(a.id)).map((a) => a.vsId))
    },
    ecosystems: async (ids) =>
      s.ecosystems
        .filter((e) => ids.includes(e.id))
        .sort((a, b) => compareIds(a.id, b.id))
        .map((e) => ({
          id: e.id,
          vsId: e.vsId,
          archived: e.archived,
          activeVersion: e.activeVersion,
          governanceFramework: e.governanceFramework ?? null,
          schemas: schemasOf([e.id])
            .sort((a, b) => compareIds(a.id, b.id))
            .map(({ issued: _i, verified: _v, ...rest }) => rest),
        })),
    ecosystemEntries: async () => ids(s.ecosystems.map((e) => e.vsId)),
    statistics: async (vs): Promise<StatMembers | null> => {
      const svc = s.services.find((x) => x.id === vs)
      if (!svc) return null
      const own = ecosystemsOf(vs)
      const corp = s.corporations.find((c) => c.vsId === vs)
      return {
        service: { issued: svc.issued, verified: svc.verified },
        accreditations: new Map(accreditationsOf(vs).map((a) => [a.id, { issued: a.issued, verified: a.verified }])),
        participations: new Map(
          s.participations
            .filter((x) => x.vsId === vs)
            .map((x) => [`${x.schemaId}|${x.role}`, { schemaId: x.schemaId, role: x.role, tu: x.tu }])
        ),
        ecosystems: new Map(own.map((e) => [e.id, { issued: e.issued, verified: e.verified }])),
        credentialSchemas: new Map(
          schemasOf(own.map((e) => e.id)).map((x) => [x.id, { issued: x.issued, verified: x.verified }])
        ),
        corporation: corp?.deposit ? { id: corp.id, tu: corp.deposit.tu } : null,
      }
    },
    service: async (vs) => {
      const x = s.services.find((v) => v.id === vs)
      return x
        ? {
            vsAccount: x.vsAccount ?? '',
            msgTypes: x.msgTypes,
            period: x.period,
            spendLimit: x.spendLimit,
            feeSpendLimit: x.feeSpendLimit,
          }
        : null
    },
    digestDids: async (digest) =>
      s.evaluations
        .filter((e) =>
          e.credentials.some((c) => c.digests && [c.digests.sha384, c.digests.sha512].some((d) => b64(d) === digest))
        )
        .map((e) => e.did),
    vtjscChanges: async () =>
      s.vtjsc.flatMap((r) => {
        const old = before?.state.vtjsc.find((x) => x.url === r.url)
        if (old && JSON.stringify(old) === JSON.stringify(r)) return []
        return [
          {
            url: r.url,
            before: before && old ? storedVtjsc(before.state, before.vprId, old).vprSchemaId : null,
            after: storedVtjsc(s, p.vprId, r).vprSchemaId,
          },
        ]
      }),
  }
}

export function viewOf(p: EvalPoint, before: EvalPoint | null = null): StreamView {
  const reader = readerOf(p)
  const ctx = contextOf(p)
  return { height: p.height, time: ctx.time, resolver: createResolver(reader, ctx), reader, reads: readsOf(p, before) }
}

const account = (a: string): string => {
  try {
    return toBech32('verana', fromBech32(a).data)
  } catch {
    return a.toLowerCase()
  }
}

const idCmp = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

export function selectionReadsOf(s: State, view: StreamView): SelectionReads {
  return {
    entriesOfAccounts: async (accounts) =>
      s.services
        .filter((x) => x.vsAccount !== null && accounts.includes(account(x.vsAccount)))
        .map((x) => x.id)
        .sort(idCmp),
    childEntries: async (vsIds) => {
      const live = s.accreditations.filter((a) => !a.deleted)
      const validators = new Set(live.filter((a) => vsIds.includes(a.vsId)).map((a) => a.id))
      return [
        ...new Set(
          live
            .filter((a) => a.validatorAccreditationId !== null && validators.has(a.validatorAccreditationId))
            .map((a) => a.vsId)
        ),
      ].sort(idCmp)
    },
    presentingEntries: async (schemaIds, after = null, limit = Number.MAX_SAFE_INTEGER) => {
      const out: { did: string; vsId: string }[] = []
      for (const vsId of s.services.map((x) => x.id).sort(idCmp)) {
        if (after !== null && idCmp(vsId, after) <= 0) continue
        if (out.length >= limit) break
        const entry = await view.resolver.cx.entry(vsId)
        if (!entry) continue
        const ref = { did: entry.currentVid, vsId }
        const local = await view.resolver.ev.localCreds(ref)
        const keys = new Set(
          (local.material?.presentations ?? [])
            .filter((x) => x.fetched && signedAt(x, view.resolver.cx.time) && SELF_PRESENTATION.test(x.serviceId))
            .flatMap((x) => x.credentialKeys)
        )
        if (local.creds.some((c) => keys.has(c.cred.key) && c.schema !== null && schemaIds.includes(c.schema.id))) {
          out.push(ref)
        }
      }
      return out
    },
    schemasByDigest: async (sri) =>
      s.schemas
        .filter((x) => x.jsonSchemaDigestSri === sri)
        .map((x) => x.id)
        .sort(idCmp),
  }
}

export function vtViewOf(p: EvalPoint, before: EvalPoint | null = null): VtView {
  const view = viewOf(p, before)
  return { ...view, sel: selectionReadsOf(p.state, view) }
}

export async function selectPairsImpl(
  prev: EvalPoint | null,
  cur: EvalPoint,
  selector: Selector
): Promise<{ did: string; vsId: string }[]> {
  const curView = vtViewOf(cur)
  const chosen = await select(prev ? vtViewOf(prev) : null, curView, selector)
  if (chosen.all) {
    const out: { did: string; vsId: string }[] = []
    for (const vsId of cur.state.services.map((x) => x.id).sort(idCmp)) out.push(...(await pairsOfEntry(curView, vsId)))
    return out
  }
  return chosen.pairs()
}

export async function changesAtImpl(
  prevPoint: EvalPoint,
  curPoint: EvalPoint,
  block: BlockInput,
  sub: SubscriptionSpec
): Promise<unknown[]> {
  const prev = vtViewOf(prevPoint)
  const cur = vtViewOf(curPoint, prevPoint)
  const record = await recordBlock(prev, cur, block)
  const pairs = await expandRecord(record, (c) => pairsOfCorporation(cur, c))
  const { channels, ...selector } = sub
  const chosen = await select(prev, cur, selector)
  const out: unknown[] = []
  for (const e of pairs) {
    if (!chosen.has(e)) continue
    const wire = renderEnvelope(e, channels)
    if (wire) out.push(wire)
  }
  return out
}

export { pairsOfEntry }
