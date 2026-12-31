import { fieldOf } from '../../core/encode/fields'
import type { Fields, SeedCtx, SeedRecord } from '../../core/types'
import { list } from '../_values'
import { VALIDATOR, VALIDATOR_TYPE } from './entities'
import {
  bondDenomOf,
  canonicalAccount,
  consensusAddressOf,
  ed25519Key,
  putBondDenom,
  putValidatorKeys,
  valoperOf,
} from './keys'
import { newSeat, SEATED, UNBONDING } from './seats'

const PAGE = 500

const nonEmpty = (value: unknown): string | null => (typeof value === 'string' && value !== '' ? value : null)

// Accounts of the validator records on a poa hold
function heldAccounts(appState: unknown): Set<string> {
  const holds = list(fieldOf(fieldOf(appState, 'poa'), 'holds'))
  const held = new Set<string>()
  for (const h of holds) {
    const address = nonEmpty(fieldOf(h, 'validator_address'))
    const account = address === null ? null : canonicalAccount(address)
    if (account !== null) held.add(account)
  }
  return held
}

// Seats from the staking validators: a record with tokens and no hold is seated, a held one is unbonding (interim).
// A seat the index already has gets only the fields the export decides; one it does not have gets the full state.
// The consensus keys of every validator record are kept for the slash events.
export async function seedSeats(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const staking = fieldOf(appState, 'staking')
  const bond = nonEmpty(fieldOf(fieldOf(staking, 'params'), 'bond_denom'))
  if (bond !== null) await putBondDenom(ctx.trx, bond)
  const denom = bond ?? (await bondDenomOf(ctx.trx))
  const held = heldAccounts(appState)
  const out: SeedRecord[] = []
  const named = new Set<string>()

  for (const v of list(fieldOf(staking, 'validators'))) {
    const operator = nonEmpty(fieldOf(v, 'operator_address'))
    const account = operator === null ? null : canonicalAccount(operator)
    if (account === null) continue
    const key = ed25519Key(fieldOf(v, 'consensus_pubkey'))
    const consensusAddress = key === null ? null : consensusAddressOf(key)
    if (consensusAddress !== null) {
      await putValidatorKeys(ctx.trx, { account, consensusAddress, createdHeight: ctx.genesis.initialHeight })
    }
    const tokens = String(fieldOf(v, 'tokens') ?? '0')
    const status = held.has(account) ? UNBONDING : BigInt(tokens) > BigInt(0) ? SEATED : null
    if (status === null) continue
    const jailed = fieldOf(v, 'jailed') === true
    named.add(account)
    const live = await ctx.store.liveKey(ctx.trx, VALIDATOR, account)
    const fields: Fields =
      live === null
        ? newSeat({
            valoper: valoperOf(account),
            consensusAddress,
            tokens: { denom, amount: tokens },
            addedAt: ctx.genesis.genesisTimeNs,
            addedHeight: ctx.genesis.initialHeight,
            addProposalId: null,
            status,
            jailed,
          })
        : { valoper: valoperOf(account), consensus_address: consensusAddress, status, jailed }
    out.push({ entityType: VALIDATOR_TYPE, key: account, fields })
  }

  // seats of the index the export does not name stay as they are
  const before = ctx.genesis.initialHeight - 1
  for (let after: number | undefined; ; ) {
    const page = await ctx.store.list(ctx.trx, VALIDATOR, {}, before, { limit: PAGE, after })
    for (const seat of page) {
      if (named.has(seat.key)) continue
      ctx.log.warn('a seat of the index is not in the export', { account: seat.key })
      out.push({ entityType: VALIDATOR_TYPE, key: seat.key, fields: {} })
    }
    if (page.length < PAGE) break
    after = page[page.length - 1].entryId
  }
  return out
}
