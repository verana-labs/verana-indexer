import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { defineRoute, parseTxHash } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from './activity'

interface TxRow {
  height: string | number
  idx: number
  code: number
  codespace: string
  log: string
}

// Result code 0, else the last occurrence that is not an account sequence mismatch, else the last
function occurrence(rows: TxRow[]): TxRow | null {
  const ok = rows.find((r) => r.code === 0)
  if (ok) return ok
  const real = rows.filter((r) => !(r.codespace === 'sdk' && r.code === 32))
  return (real.length > 0 ? real : rows).at(-1) ?? null
}

export default defineRoute({
  path: '/v5/indexer/tx/{tx_hash}',
  pathParams: { tx_hash: parseTxHash },
  response: 'GetTransactionResponse',
  handler: async (ctx) => {
    const hash = (ctx.params.tx_hash as string).toUpperCase()
    const rows = (await ctx
      .db('txs')
      .select('height', 'idx', 'code', 'codespace', 'log')
      .where('hash', hash)
      .where('height', '<=', String(ctx.height))
      .orderBy([{ column: 'height' }, { column: 'idx' }])) as TxRow[]
    const tx = occurrence(rows)
    if (tx === null) {
      return {
        tx_hash: hash,
        status: 'UNKNOWN',
        height: null,
        time: null,
        code: null,
        codespace: null,
        log: null,
        activity: [],
        proposal_executions: [],
      }
    }
    const failed = tx.code !== 0
    const block = await ctx.db('blocks').select('time_ns').where('height', String(tx.height)).first()
    if (!block) throw new Error(`block ${tx.height} of a recorded transaction is not stored`)
    const items = ctx
      .db('activity_items')
      .select(...ACTIVITY_COLUMNS)
      .where('tx_hash', hash)
      .where('height', String(tx.height))
      .orderBy('id')
    // the fee deduction of a failed transaction is its only block-level effect
    if (failed) items.where('entity_type', 'FEE_GRANT').whereNull('msg')
    const executions = failed
      ? []
      : await ctx
          .db('tx_exec')
          .select('proposal_id', 'executor_result')
          .where({ height: String(tx.height), tx_idx: tx.idx })
          .orderBy('seq')
    return {
      tx_hash: hash,
      status: failed ? 'FAILED' : 'EXECUTED',
      height: encodeInt64(tx.height),
      time: encodeTimeNs(BigInt(block.time_ns), 'sub'),
      code: tx.code,
      codespace: tx.codespace,
      log: tx.log,
      activity: ((await items) as ActivityRow[]).map(renderActivityItem),
      proposal_executions: executions.map((e: { proposal_id: string; executor_result: string }) => ({
        proposal_id: e.proposal_id,
        executor_result: e.executor_result,
      })),
    }
  },
})
