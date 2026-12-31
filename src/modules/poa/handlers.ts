import { writeEntity } from '../../core/activity/write_entity'
import { attrOf } from '../../core/batch/msg_fields'
import { nativeCoin } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import type { Handler, HandlerCtx, MsgHook, MsgHookCtx } from '../../core/types'
import { VALIDATOR } from './entities'
import {
  accountOfConsensus,
  accountOfValoper,
  bondDenomOf,
  canonicalAccount,
  consensusAddressOf,
  consensusOfAccount,
  ed25519Key,
  putValidatorKeys,
  valoperOf,
} from './keys'
import { changeSeat, endSeat, liveSeat, newSeat, UNBONDED, UNBONDING, unbondingSeat } from './seats'

const MSG_ADD = '/verana.poa.v1.MsgAddValidator'
const MSG_SELF_REMOVE = '/verana.poa.v1.MsgSelfRemoveValidator'

const required = (ctx: HandlerCtx, name: string): string => {
  const value = attrOf(ctx.event, name)
  if (value === null || value === '') throw new Error(`${ctx.event.type}: attribute ${name} is missing`)
  return value
}

const accountAttr = (ctx: HandlerCtx, name: string): string => {
  const raw = required(ctx, name)
  const account = canonicalAccount(raw)
  if (account === null) throw new Error(`${ctx.event.type}: ${name} "${raw}" is not an address`)
  return account
}

// The consensus key of the MsgAddValidator of the batch: its decoded message, else the `msg` of the event
function pubkeyOf(ctx: HandlerCtx): Uint8Array | null {
  const msg = ctx.batch.msg
  if (msg && msg.typeUrl === MSG_ADD) {
    const key = ed25519Key(fieldOf(msg.value, 'pubkey'))
    if (key) return key
  }
  const text = ctx.batch.events.find((e) => e.attrs.msg !== undefined)?.attrs.msg
  if (text === undefined) return null
  try {
    return ed25519Key(fieldOf(JSON.parse(text), 'pubkey'))
  } catch {
    return null
  }
}

// Records the consensus address of the validator the batch seats
async function recordKey(ctx: HandlerCtx, account: string): Promise<string | null> {
  const key = pubkeyOf(ctx)
  if (key === null) return consensusOfAccount(ctx.trx, account)
  const consensusAddress = consensusAddressOf(key)
  await putValidatorKeys(ctx.trx, { account, consensusAddress, createdHeight: ctx.block.height })
  return consensusAddress
}

// The seat opens at add_validator; the staking event of a new record only gives its key a head start
const createValidator: Handler = async (ctx) => {
  const account = accountOfValoper(required(ctx, 'validator'))
  await recordKey(ctx, account)
}

const addValidator: Handler = async (ctx) => {
  const account = accountAttr(ctx, 'validator')
  const consensusAddress = await recordKey(ctx, account)
  // a re-seat of a record whose unbonding was not complete: that seat ends
  const open = await liveSeat(ctx, account)
  if (open) await endSeat(ctx, open, 'RESEATED')
  const entryId = await ctx.store.newEntry(ctx.trx, VALIDATOR, account)
  await writeEntity(
    ctx,
    VALIDATOR,
    entryId,
    account,
    newSeat({
      valoper: valoperOf(account),
      consensusAddress,
      tokens: nativeCoin(required(ctx, 'tokens'), await bondDenomOf(ctx.trx)),
      addedAt: ctx.block.timeNs,
      addedHeight: ctx.block.height,
      addProposalId: ctx.batch.proposalId,
    })
  )
}

// COUNCIL by the council's message, SELF by the validator's own; an execution that lost its message is told by the signer
function removalOf(ctx: HandlerCtx, account: string): 'COUNCIL' | 'SELF' {
  const type = ctx.batch.msg?.typeUrl
  if (type !== undefined) return type === MSG_SELF_REMOVE ? 'SELF' : 'COUNCIL'
  return ctx.batch.signer !== null && canonicalAccount(ctx.batch.signer) === account ? 'SELF' : 'COUNCIL'
}

const removeValidator: Handler = async (ctx) => {
  const account = accountAttr(ctx, 'validator')
  const seat = await liveSeat(ctx, account)
  if (seat === null) throw new Error(`remove_validator: ${account} has no seat`)
  await changeSeat(ctx, seat, account, {
    status: UNBONDING,
    removed_at: ctx.block.timeNs,
    removed_height: ctx.block.height,
    removal: removalOf(ctx, account),
    remove_proposal_id: ctx.batch.proposalId === null ? null : BigInt(ctx.batch.proposalId),
  })
}

// Any unbonding completion fires it; the oldest unbonding seat of that validator ends
const completeUnbonding: Handler = async (ctx) => {
  const valoper = attrOf(ctx.event, 'validator')
  const account = valoper === null ? null : canonicalAccount(valoper)
  if (account === null) return
  const delegator = attrOf(ctx.event, 'delegator')
  if (delegator !== null && canonicalAccount(delegator) !== account) return
  const seat = await unbondingSeat(ctx, valoperOf(account))
  if (seat === null) return
  const done = { status: UNBONDED, unbonded_at: ctx.block.timeNs, unbonded_height: ctx.block.height }
  // a seat a re-seat ended is already closed
  const ended = seat.version.fields.deleted === true
  await changeSeat(ctx, seat, account, done, ended ? undefined : { reason: 'UNBONDED', txHash: null })
}

async function setJailed(ctx: HandlerCtx | MsgHookCtx, account: string, jailed: boolean): Promise<void> {
  const seat = await liveSeat(ctx, account)
  if (seat === null) {
    ctx.log.warn('jail change for an account without a seat', { account, jailed })
    return
  }
  if (seat.version.fields.jailed === jailed) return
  await changeSeat(ctx, seat, account, { jailed })
}

// Only the shapes that carry `jailed` change the state; it is a consensus address
const slash: Handler = async (ctx) => {
  const consensusAddress = attrOf(ctx.event, 'jailed')
  if (consensusAddress === null || consensusAddress === '') return
  const account = await accountOfConsensus(ctx.trx, consensusAddress)
  if (account === null) {
    ctx.log.warn('jail of an unknown consensus address', { consensus_address: consensusAddress })
    return
  }
  await setJailed(ctx, account, true)
}

// MsgUnjail emits no event; its validator_addr is the operator address of the seat
const unjail: MsgHook = async (ctx) => {
  const raw = fieldOf(ctx.msg.value, 'validator_addr')
  const account = typeof raw === 'string' ? canonicalAccount(raw) : null
  if (account === null) return
  await setJailed(ctx, account, false)
}

export const POA_HANDLERS: Record<string, Handler> = {
  'poa/add_validator': addValidator,
  'poa/remove_validator': removeValidator,
  'staking/create_validator': createValidator,
  'staking/complete_unbonding': completeUnbonding,
  'slashing/slash': slash,
}

export const UNJAIL = '/cosmos.slashing.v1beta1.MsgUnjail'
export const POA_HOOKS: Record<string, MsgHook> = { [UNJAIL]: unjail }
