import type { Db } from '../../core/types'
import type { StateReads } from '../../modules/ac/derived'
import { createResolver, type Resolver } from '../../resolver/eval'
import { SqlStateReader, type StatePoint } from '../../resolver/state'
import { ecsWhitelistAt } from '../../resolver/whitelist'
import type { ApiState } from '../framework'

// The indexed VPR: the one of the state, else of the earliest segment
export const vprIdOf = (state: ApiState): string =>
  state.vprId ?? state.segments[0]?.vprId ?? state.segments[0]?.chainId ?? ''

// A resolver over the chain state at a block
export async function resolverAt(db: Db, state: ApiState, point: StatePoint, reads?: StateReads): Promise<Resolver> {
  const version = await ecsWhitelistAt(db, point.height)
  return createResolver(new SqlStateReader(db, point, reads), {
    vprId: vprIdOf(state),
    height: point.height,
    time: point.timeNs,
    ecsWhitelist: version?.ecosystemIds ?? [],
    historyComplete: state.historyComplete,
  })
}
