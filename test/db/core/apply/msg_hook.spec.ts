import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../../src/core/registry'
import { type DecodedMsg, defineModule, type MsgHook } from '../../../../src/core/types'
import { blk, genesisDoc, MemorySource, SEC, sdk, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import fxCore, { NUMERIC } from '../../../fixtures/modules_m1a/fx_core'
import type { TestDb } from '../harness'
import { items, makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const UNJAIL = '/cosmos.slashing.v1beta1.MsgUnjail'

const unjail = (who: string): DecodedMsg => ({ typeUrl: UNJAIL, value: { validator_addr: who }, inner: null })
const other: DecodedMsg = { typeUrl: '/cosmos.bank.v1beta1.MsgSend', value: {}, inner: null }

interface Call {
  height: number
  msgIndex: number | null
  who: unknown
  origin: string
  event: null
}

function hookModule(calls: Call[], emitItem = false) {
  const hook: MsgHook = async (ctx) => {
    calls.push({
      height: ctx.block.height,
      msgIndex: ctx.batch.msgIndex,
      who: (ctx.msg.value as { validator_addr: string }).validator_addr,
      origin: ctx.batch.origin,
      event: ctx.event,
    })
    control.order.push(`hook:${ctx.block.height}:${ctx.batch.msgIndex}`)
    if (emitItem) {
      const id = ctx.block.height
      await ctx.items.emit(ctx, NUMERIC, id, String(id), { name: 'unjailed' })
      await ctx.store.write(ctx.trx, NUMERIC, id, ctx.block.height, { name: 'unjailed' })
    }
  }
  return defineModule({
    name: 'hooks',
    entities: [],
    handlers: {},
    msgHooks: { [UNJAIL]: hook },
    skips: [],
    seedAfter: [],
    ticks: [],
  })
}

const run = async (calls: Call[], blocks: ReturnType<typeof blk>[], emitItem = false) => {
  const registry = buildRegistry([fxCore, hookModule(calls, emitItem)])
  const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), { registry }).run()
  expect(result.error).toBeNull()
  return result
}

describe('message hooks (A10)', () => {
  test('a message with no event of its own runs its hook once, with the decoded message and no event', async () => {
    const calls: Call[] = []
    await run(calls, [blk(1, T0, { txs: [tx([sdk('message', 0)], {}, [unjail('verana1val')])] })])
    expect(calls).toEqual([{ height: 1, msgIndex: 0, who: 'verana1val', origin: 'TX', event: null }])
  })

  test('the hook runs in batch order, after the events of its own batch, and an item it emits is a TX item', async () => {
    const calls: Call[] = []
    const block = blk(1, T0, {
      txs: [
        tx(
          [vev('fx_create', { id: '5', name: 'a' }, 0), sdk('message', 1), vev('fx_create', { id: '6', name: 'b' }, 2)],
          {},
          [other, unjail('verana1val'), other]
        ),
      ],
    })
    await run(calls, [block], true)
    expect(control.order).toEqual(['1:TX:0:fx_create', 'hook:1:1', '1:TX:2:fx_create'])
    const emitted = (await items(t.db)).find((i) => i.entity_key === '1')
    expect(emitted).toMatchObject({
      origin: 'TX',
      msg: 'MsgUnjail',
      msg_type_url: UNJAIL,
      event_module: null,
      event_type: null,
      entity_type: 'FX_NUMERIC',
      height: '1',
    })
    expect(emitted?.tx_hash).toBeTruthy()
  })

  test('two messages of one transaction and of two blocks run it each, in order', async () => {
    const calls: Call[] = []
    await run(calls, [
      blk(1, T0, { txs: [tx([sdk('message', 0), sdk('message', 1)], {}, [unjail('a'), unjail('b')])] }),
      blk(2, T0 + SEC, { txs: [tx([sdk('message', 0)], {}, [unjail('c')])] }),
    ])
    expect(calls.map((c) => [c.height, c.msgIndex, c.who])).toEqual([
      [1, 0, 'a'],
      [1, 1, 'b'],
      [2, 0, 'c'],
    ])
  })

  test('a failed transaction runs no hook (the ante batch only)', async () => {
    const calls: Call[] = []
    await run(calls, [blk(1, T0, { txs: [tx([sdk('message', 0)], { code: 5 }, [unjail('a')])] })])
    expect(calls).toEqual([])
  })

  test('another message type runs no hook', async () => {
    const calls: Call[] = []
    await run(calls, [blk(1, T0, { txs: [tx([sdk('message', 0)], {}, [other])] })])
    expect(calls).toEqual([])
  })

  test('a block with no transaction runs no hook', async () => {
    const calls: Call[] = []
    await run(calls, [blk(1, T0), blk(2, T0 + SEC)])
    expect(calls).toEqual([])
  })

  test('a hook that fails stops the applier at its block', async () => {
    const failing = defineModule({
      name: 'hooks',
      entities: [],
      handlers: {},
      msgHooks: {
        [UNJAIL]: () => {
          throw new Error('boom')
        },
      },
      skips: [],
      seedAfter: [],
      ticks: [],
    })
    const registry = buildRegistry([fxCore, failing])
    const result = await makeApplier(
      t,
      new MemorySource(genesisDoc('test-1', 1, G_TIME), [
        blk(1, T0, { txs: [tx([sdk('message', 0)], {}, [unjail('a')])] }),
      ]),
      { registry }
    ).run()
    expect(result.status).toBe('stopped')
    expect(result.processedHeight).toBe(0)
  })
})

describe('message hooks in the registry', () => {
  const hook: MsgHook = () => undefined
  const mod = (name: string, key: string) =>
    defineModule({ name, entities: [], handlers: {}, msgHooks: { [key]: hook }, skips: [], seedAfter: [], ticks: [] })

  test('the registry lists them by type URL; a module without hooks adds none', () => {
    const registry = buildRegistry([mod('a', UNJAIL), fxCore])
    expect([...registry.msgHooks.keys()]).toEqual([UNJAIL])
    expect(buildRegistry([fxCore]).msgHooks.size).toBe(0)
  })

  test('a type URL registered twice or malformed fails the registry', () => {
    expect(() => buildRegistry([mod('a', UNJAIL), mod('b', UNJAIL)])).toThrow(/registered by a and b/)
    expect(() => buildRegistry([mod('a', 'MsgUnjail')])).toThrow(/not a type URL/)
  })
})
