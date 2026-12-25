import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../src/api/framework/registry'
import type { Registry } from '../../../src/core/registry'
import type { DecodedMsg } from '../../../src/core/types'
import { loadM1Registry } from '../../helper/m1_registry'
import { chainEvent, handlerCtx, txBatch } from '../core/harness'
import { type ApiFixture, LAST, openApiFixture } from './harness'

let fx: ApiFixture
let registry: Registry
const T0 = 1764597200n * 1000000000n

const wire = (over: Record<string, unknown>) => ({
  trustDepositRate: '50000000000000000',
  mainFiatCurrency: 'USD',
  tuPegValueGenesis: '100000000000000000000',
  tuDecayRate: '1000000000000000',
  epochLength: '60s',
  vuaRewardRate: '50000000000000000',
  vnaTotalSupply: '1000002000031000000',
  networkGasPrice: '250000000000',
  maxGasPerMsgType: [],
  ...over,
})

async function update(
  height: number,
  params: Record<string, unknown>,
  keys: string[] | null,
  attrs: Record<string, string>
) {
  const msg: DecodedMsg = {
    typeUrl: '/verana.td.v1.MsgUpdateParams',
    value: { signer: 'verana1council', params, ...(keys ? { keys } : {}) },
    inner: null,
  }
  const batch = txBatch(msg, { origin: 'PROPOSAL', proposalId: '4', signer: 'verana1council' })
  const event = chainEvent('update_module_parameters', { module: 'td', msg_index: '0', ...attrs }, { module: 'td' })
  await fx.t.db.transaction(async (trx) => {
    await (registry.handler('td/update_module_parameters') as NonNullable<ReturnType<Registry['handler']>>)(
      handlerCtx(fx.t, trx, height, T0 + BigInt(height), batch, event)
    )
    await fx.t.items.flush(trx)
  })
}

async function closeEpoch(height: number, attrs: Record<string, string>) {
  const batch = txBatch(null, { origin: 'END_BLOCK', txIndex: null, txHash: null, msgIndex: null })
  const event = chainEvent(
    'close_epoch',
    { module: 'td', epoch: '3', ...attrs },
    { module: 'td', msgIndex: null, mode: 'EndBlock' }
  )
  await fx.t.db.transaction(async (trx) => {
    await (registry.handler('td/close_epoch') as NonNullable<ReturnType<Registry['handler']>>)(
      handlerCtx(fx.t, trx, height, T0 + BigInt(height), batch, event)
    )
    await fx.t.items.flush(trx)
  })
}

const OLD = '0.001000000000000000'
const NEXT = '0.002000000000000000'
const LATER = '0.003000000000000000'
const LATEST = '0.004000000000000000'

beforeAll(async () => {
  registry = await loadM1Registry()
  fx = await openApiFixture({ routes: await loadRoutes() })
  await update(LAST + 1, wire({ tuDecayRate: '2000000000000000' }), ['tu_decay_rate'], { pending_tu_decay_rate: NEXT })
  await update(LAST + 2, wire({ trustDepositRate: '70000000000000000' }), ['trust_deposit_rate'], {
    pending_tu_decay_rate: NEXT,
  })
  await closeEpoch(LAST + 3, { applied_tu_decay_rate: NEXT })
  await update(LAST + 4, wire({ tuDecayRate: '3000000000000000' }), ['tu_decay_rate'], { pending_tu_decay_rate: LATER })
  await update(LAST + 5, wire({ tuDecayRate: '2000000000000000' }), ['tu_decay_rate'], {})
  await update(LAST + 6, wire({ tuDecayRate: '2000000000000000' }), null, { pending_tu_decay_rate: LATEST })
  const top = LAST + 6
  await fx.t.db('indexer_state').where('id', 1).update({ processed_height: top, chain_applied_height: top })
  await fx.t.db('segments').orderBy('seq', 'desc').limit(1).update({ last_height: top })
  fx.api.notifyProcessed()
})
afterAll(async () => {
  await fx?.close()
})

const td = async (height: number) => {
  const reply = await fx.get('/v5/trust-deposit/params', { 'at-block-height': String(height) })
  expect(reply.status).toBe(200)
  return reply.json
}

describe('x/td pending rate in the response (L2955-2967)', () => {
  test('before any change the rate is the genesis rate and nothing is pending', async () => {
    const body = await td(LAST)
    expect(body.params.tu_decay_rate).toBe(OLD)
    expect(body.pending_tu_decay_rate).toBeNull()
  })

  test('a named rate is pending and the rate in force stays', async () => {
    const body = await td(LAST + 1)
    expect(body.params.tu_decay_rate).toBe(OLD)
    expect(body.pending_tu_decay_rate).toBe(NEXT)
  })

  test('another key leaves the pending rate alone', async () => {
    const body = await td(LAST + 2)
    expect(body.params.trust_deposit_rate).toBe('0.070000000000000000')
    expect(body.params.tu_decay_rate).toBe(OLD)
    expect(body.pending_tu_decay_rate).toBe(NEXT)
  })

  test('close_epoch with applied_tu_decay_rate makes it the rate in force and clears the pending rate', async () => {
    const body = await td(LAST + 3)
    expect(body.params.tu_decay_rate).toBe(NEXT)
    expect(body.pending_tu_decay_rate).toBeNull()
    expect((await td(LAST + 2)).pending_tu_decay_rate).toBe(NEXT)
  })

  test('a new pending rate, then naming the rate in force clears it', async () => {
    const pending = await td(LAST + 4)
    expect(pending.params.tu_decay_rate).toBe(NEXT)
    expect(pending.pending_tu_decay_rate).toBe(LATER)
    const cleared = await td(LAST + 5)
    expect(cleared.params.tu_decay_rate).toBe(NEXT)
    expect(cleared.pending_tu_decay_rate).toBeNull()
  })

  test('a message without keys carries the rate in force and takes the pending rate from the attribute', async () => {
    const body = await td(LAST + 6)
    expect(body.params.tu_decay_rate).toBe(NEXT)
    expect(body.pending_tu_decay_rate).toBe(LATEST)
  })

  test('without the header the last processed block answers', async () => {
    const reply = await fx.get('/v5/trust-deposit/params')
    expect(reply.json.block_height).toBe(String(LAST + 6))
    expect(reply.json.pending_tu_decay_rate).toBe(LATEST)
  })
})
