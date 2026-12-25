import { sameState } from '../../core/genesis/seed'
import type { Fields, SeedCtx, SeedRecord, Version } from '../../core/types'
import { type Json, text, timeOf } from '../_values'
import { listIn } from '../co/seed'
import { endedAtGenesis } from './end'
import { ACCREDITATION, ACCREDITATION_TYPE } from './entities'
import { ONBOARDING_STATES, roleName } from './roles'

const CHUNK = 2000
const NS_PER_SECOND = BigInt(1000000000)
const MARKER_NAMES = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']

const exportedOf = (appState: unknown): Json[] => listIn(appState, 'ac', 'accreditations')

// A genesis time is an RFC 3339 text, or whole seconds as an integer text; unset and 0 are null
function genesisTime(value: unknown): bigint | null {
  const s = text(value)
  if (/^-?\d+$/.test(s)) return s === '0' ? null : BigInt(s) * NS_PER_SECOND
  return timeOf(value)
}

const idOrNull = (value: unknown): number | null => {
  const s = text(value)
  return s === '' || s === '0' ? null : Number(s)
}

function stateOf(value: unknown): string {
  const s = text(value)
  const name = /^\d+$/.test(s) ? ONBOARDING_STATES[Number(s) - 1] : s
  if (name !== 'PENDING' && name !== 'VALIDATED') throw new Error(`genesis accreditation: onboarding_state ${s}`)
  return name
}

function fieldsOf(e: Json): Fields {
  const role = roleName(e.role)
  const created = genesisTime(e.created)
  const lastChange = genesisTime(e.onboarding_last_state_change)
  if (role === null) throw new Error(`genesis accreditation ${text(e.id)}: role ${text(e.role)}`)
  if (created === null || lastChange === null)
    throw new Error(`genesis accreditation ${text(e.id)} has no created time`)
  const rate = text(e.vua_reward_rate)
  return {
    id: Number(e.id),
    schema_id: Number(e.schema_id),
    role,
    vs_id: Number(e.vs_id),
    created,
    effective_from: genesisTime(e.effective_from),
    effective_until: genesisTime(e.effective_until),
    validation_fees: text(e.validation_fees) || '0',
    issuance_fees: text(e.issuance_fees) || '0',
    verification_fees: text(e.verification_fees) || '0',
    validator_accreditation_id: idOrNull(e.validator_accreditation_id),
    onboarding_state: stateOf(e.onboarding_state),
    onboarding_exp: genesisTime(e.onboarding_exp),
    onboarding_last_state_change: lastChange,
    onboarding_fees: text(e.onboarding_fees) || '0',
    onboarding_deposit: text(e.onboarding_deposit) || '0',
    onboarding_funding_account: text(e.onboarding_funding_account),
    onboarding_summary_digest: text(e.onboarding_summary_digest),
    issuance_fee_discount: text(e.issuance_fee_discount) || '0',
    verification_fee_discount: text(e.verification_fee_discount) || '0',
    vua_reward_rate: rate === '' ? null : rate,
  }
}

// The marker an entry the index already holds ended keeps (the export still carries it until its sweep)
function heldMarker(held: Version): Fields {
  const marker: Fields = {}
  for (const name of MARKER_NAMES) marker[name] = held.fields[name]
  return marker
}

// Genesis `ac.accreditations[]`: every field as given. An entry due at the genesis time is seeded ended at the initial
// height; one the index holds ended keeps its own end, and one it holds unchanged is left to its sweep.
export async function seedAccreditations(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const exported = exportedOf(appState)
  const records: SeedRecord[] = []
  const { initialHeight, genesisTimeNs } = ctx.genesis
  for (let at = 0; at < exported.length; at += CHUNK) {
    const chunk = exported.slice(at, at + CHUNK)
    const held =
      initialHeight <= 1
        ? new Map<number, Version>()
        : await ctx.store.getMany(
            ctx.trx,
            ACCREDITATION,
            chunk.map((e) => Number(e.id)),
            initialHeight - 1
          )
    for (const e of chunk) {
      const fields = fieldsOf(e)
      const previous = held.get(Number(e.id))
      if (previous?.fields.deleted === true) Object.assign(fields, heldMarker(previous))
      else if (!previous || !sameState(ACCREDITATION, previous.fields, fields))
        Object.assign(fields, endedAtGenesis(fields, genesisTimeNs, initialHeight) ?? {})
      records.push({ entityType: ACCREDITATION_TYPE, key: text(e.id), fields })
    }
  }
  return records
}
