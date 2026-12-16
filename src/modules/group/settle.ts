import type { HandlerCtx } from '../../core/types'
import { closureOf, stashClosure, stashed } from './close'
import { envOf } from './context'
import { proposalAt } from './data'

// A proposal's messages run after x/group has tallied it. Before a message of the execution changes the group, take the
// tally of the executing proposal, so that EventExec closes it with the state the chain used.
export async function settleExecuting(ctx: HandlerCtx): Promise<void> {
  if (ctx.batch.origin !== 'PROPOSAL' || !ctx.batch.proposalId) return
  const id = Number(ctx.batch.proposalId)
  const env = envOf(ctx)
  if (stashed(env.trx, id)) return
  const row = await proposalAt(env, id)
  if (row === null) return
  const closure = await closureOf(env, row)
  if (closure) stashClosure(env.trx, id, closure)
}
