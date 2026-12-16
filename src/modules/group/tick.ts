import type { BlockCtx, TickSource, Trx } from '../../core/types'
import { closureOf } from './close'
import { type Env, fixWeights } from './data'
import { GROUP_PROPOSAL } from './entities'

const SUBMITTED = 'PROPOSAL_STATUS_SUBMITTED'

// x/group's end blocker: a submitted proposal whose voting period ended before the block time is tallied, with no event
export const voteTally: TickSource = {
  name: 'group_vote_tally',
  async nextDue(trx: Trx): Promise<bigint | null> {
    const row = (await trx('group_proposal_v')
      .whereNull('valid_to')
      .where('status', SUBMITTED)
      .min('voting_period_end as due')
      .first()) as { due: string | null } | undefined
    return row?.due ? BigInt(row.due) + BigInt(1) : null
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint): Promise<void> {
    const env: Env = { trx: ctx.trx, store: ctx.store, height, timeNs }
    const rows = (await ctx
      .trx('group_proposal_v')
      .whereNull('valid_to')
      .where('status', SUBMITTED)
      .where('voting_period_end', '<', timeNs.toString())
      .orderBy([{ column: 'voting_period_end' }, { column: 'entry_id' }])
      .select('entry_id')) as { entry_id: string }[]
    for (const r of rows) {
      const id = Number(r.entry_id)
      const row = await ctx.store.get(ctx.trx, GROUP_PROPOSAL, id, height)
      if (row === null) continue
      const closure = await closureOf(env, row)
      if (closure === null) continue
      await ctx.store.write(ctx.trx, GROUP_PROPOSAL, id, height, {
        status: closure.status,
        final_tally_result: closure.tally,
        modified_at: timeNs,
      })
      await fixWeights(ctx.trx, closure.weights, height)
    }
  },
}
