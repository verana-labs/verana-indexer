import { setTimeout as sleep } from 'node:timers/promises'
import {
  accountParser,
  applyAfterIdPage,
  applyIdPage,
  applySortPage,
  atHeight,
  defineRoute,
  enumParser,
  finishSortPage,
  listParser,
  notFound,
  param,
  parseBoolean,
  parseDecimal,
  parseDigest,
  parseTimestamp,
  parseUint64,
  type Route,
  stringParser,
  upToHeight,
} from '../../src/api/framework'
import { parseFieldRegistry } from './registry_shape'

export const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr'] as const

// Registry objects of the test routes: block_height and the payload are M1b, `later` belongs to M2
export const TEST_REGISTRY = parseFieldRegistry(
  [
    'object\tfield\tkind\towner_milestone\tstatus\tspec_line\tnote',
    ...['TestVersions', 'TestAtHeight', 'TestItems', 'TestRanked', 'TestEvents', 'TestEcho'].flatMap((o) => [
      `${o}\tblock_height\tderived\tM1b\tpending\t1\t`,
      `${o}\tlater\tderived\tM2\tpending\t1\t`,
    ]),
    'TestVersions\tversions\tderived\tM1b\tpending\t1\t',
    'TestAtHeight\tparams\tderived\tM1b\tpending\t1\t',
    'TestItems\tactivity\tderived\tM1b\tpending\t1\t',
    'TestRanked\tactivity\tderived\tM1b\tpending\t1\t',
    'TestEvents\tevents\tderived\tM1b\tpending\t1\t',
    'TestEvents\tnext_after_id\tderived\tM1b\tpending\t1\t',
    'TestEcho\tparams\tderived\tM1b\tpending\t1\t',
    'TestNoHeight\theight\tderived\tM1b\tpending\t1\t',
    'TestStopped\tis_running\tderived\tM1b\tpending\t1\t',
  ].join('\n')
)

const text = (v: unknown): string | null => (v === null || v === undefined ? null : String(v))

const item = (r: Record<string, unknown>) => ({
  id: String(r.id),
  height: String(r.height),
  entity_type: r.entity_type,
  entity_key: r.entity_key,
})

const moduleParam = param('module', enumParser(MODULES), { required: true })

export const testRoutes = (): Route[] => [
  // every version of a module's params up to the response block
  defineRoute({
    path: '/v5/test/versions',
    response: 'TestVersions',
    params: [moduleParam],
    handler: async (ctx) => {
      const rows = await ctx
        .db(`module_params_${ctx.params.module}_v`)
        .where('valid_from', '<=', ctx.height)
        .orderBy('valid_from')
      return {
        versions: rows.map((r: Record<string, unknown>) => ({
          valid_from: String(r.valid_from),
          valid_to: text(r.valid_to),
        })),
      }
    },
  }),
  // the version in force at the response block, through the range predicate and the shortcut
  defineRoute({
    path: '/v5/test/at-height',
    response: 'TestAtHeight',
    params: [moduleParam],
    handler: async (ctx) => {
      const rows = await atHeight(ctx.db(`module_params_${ctx.params.module}_v as v`), ctx.view, {
        alias: 'v',
        current: true,
      }).select('v.valid_from', 'v.valid_to')
      if (rows.length === 0) throw notFound('no version')
      return {
        params: { valid_from: String(rows[0].valid_from), shortcut: ctx.view.current, chain_id: ctx.segment.chainId },
      }
    },
  }),
  defineRoute({
    path: '/v5/test/items',
    response: 'TestItems',
    pagination: 'id',
    params: [param('entity_type', stringParser(64))],
    handler: async (ctx) => {
      const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view)
      if (ctx.params.entity_type) q.where('entity_type', ctx.params.entity_type)
      const rows = ctx.page.kind === 'id' ? await applyIdPage(q, ctx.page, 'id') : []
      return { activity: rows.map(item) }
    },
  }),
  defineRoute({
    path: '/v5/test/changes',
    response: 'TestItems',
    pagination: 'id',
    page: { sort: false, order: 'asc' },
    handler: async (ctx) => {
      const q = ctx.db('activity_items').where('height', ctx.height)
      const rows = ctx.page.kind === 'id' ? await applyIdPage(q, ctx.page, 'id') : []
      return { activity: rows.map(item) }
    },
  }),
  defineRoute({
    path: '/v5/test/ranked',
    response: 'TestRanked',
    pagination: 'sort',
    page: { limit: { min: 1, max: 50, default: 4 }, sortColumns: [{ name: 'height', type: 'int8' }] },
    params: [param('entity_type', stringParser(64))],
    handler: async (ctx) => {
      if (ctx.page.kind !== 'sort') throw new Error('page')
      const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view)
      if (ctx.params.entity_type) q.where('entity_type', ctx.params.entity_type)
      const rows = await applySortPage(q, ctx.page, 'id')
      const page = finishSortPage(rows as Record<string, unknown>[], ctx.page, {
        id: (r) => String(r.id),
        value: (r) => String(r.height),
      })
      return { activity: page.rows.map(item), ...('next_cursor' in page ? { next_cursor: page.next_cursor } : {}) }
    },
  }),
  defineRoute({
    path: '/v5/test/events',
    response: 'TestEvents',
    pagination: 'after-id',
    page: { limit: { min: 1, max: 1024, default: 100 } },
    handler: async (ctx) => {
      if (ctx.page.kind !== 'after-id') throw new Error('page')
      const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view)
      const rows = await applyAfterIdPage(q, ctx.page, { id: 'id', height: 'height' })
      return { events: rows.map(item), next_after_id: rows.length ? String(rows[rows.length - 1].id) : null }
    },
  }),
  // the header is ignored and the body has no block_height
  defineRoute({
    path: '/v5/test/no-height',
    response: 'TestNoHeight',
    atBlockHeight: false,
    echoBlockHeight: false,
    handler: (ctx) => ({ height: String(ctx.height) }),
  }),
  defineRoute({
    path: '/v5/test/stopped',
    response: 'TestStopped',
    whenStopped: true,
    atBlockHeight: false,
    echoBlockHeight: false,
    handler: (ctx) => ({ is_running: ctx.state.isRunning }),
  }),
  // one parameter of every kind, echoed in its normal form
  defineRoute({
    path: '/v5/test/echo',
    response: 'TestEcho',
    params: [
      param('ids', listParser(parseUint64)),
      param('accounts', listParser(accountParser(), { max: 64 })),
      param('account', accountParser()),
      param('digest', parseDigest),
      param('at', parseTimestamp),
      param('rate', parseDecimal),
      param('flag', parseBoolean),
      param('role', enumParser(['ISSUER', 'HOLDER'])),
      param('a', parseUint64),
      param('b', parseUint64),
      param('c', parseUint64),
      param('d', parseUint64, { default: BigInt(9) }),
    ],
    exclusive: [['a', 'b']],
    requires: { c: ['a'] },
    handler: (ctx) => {
      const p = ctx.params
      return {
        params: {
          ids: p.ids?.map(String),
          accounts: p.accounts?.map((a: { text: string }) => a.text),
          account: p.account?.text,
          digest: p.digest?.text,
          at: p.at === undefined ? undefined : String(p.at),
          rate: p.rate?.text,
          flag: p.flag,
          role: p.role,
          d: String(p.d),
        },
      }
    },
  }),
  defineRoute({
    path: '/v5/test/posted',
    methods: ['GET', 'POST'],
    response: 'TestEcho',
    handler: () => ({ params: {} }),
  }),
  defineRoute({
    path: '/v5/test/slow',
    response: 'TestEcho',
    params: [param('ms', parseUint64, { required: true })],
    handler: async (ctx) => {
      await sleep(Number(ctx.params.ms), undefined, { signal: ctx.signal }).catch(() => undefined)
      return { params: {} }
    },
  }),
  defineRoute({
    path: '/v5/test/slow-sql',
    response: 'TestEcho',
    handler: async (ctx) => {
      await ctx.db.raw('SELECT pg_sleep(30)')
      return { params: {} }
    },
  }),
  defineRoute({
    path: '/v5/test/connection-lost',
    response: 'TestEcho',
    handler: async (ctx) => {
      await ctx.db.raw('SELECT pg_terminate_backend(pg_backend_pid())')
      return { params: {} }
    },
  }),
  defineRoute({
    path: '/v5/test/boom',
    response: 'TestEcho',
    handler: () => {
      throw new Error('select * from secret_table where token = $1 at /srv/app/src/x.ts:12')
    },
  }),
  defineRoute({
    path: '/v5/test/boom-sql',
    response: 'TestEcho',
    handler: async (ctx) => {
      await ctx.db.raw('SELEC nope FROM nowhere')
      return { params: {} }
    },
  }),
  defineRoute({
    path: '/v5/test/missing',
    response: 'TestEcho',
    handler: () => {
      throw notFound('no entry with that key')
    },
  }),
  defineRoute({
    path: '/v5/test/big',
    response: 'TestEcho',
    handler: () => ({ params: { n: BigInt('18446744073709551615') } }),
  }),
]
