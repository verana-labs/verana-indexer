import type { ApiState } from '../api/framework/state'
import { resolverAt } from '../api/verifiable-trust/context'
import type { Db } from '../core/types'
import type { CredentialTrust } from './types'

export type { CredentialTrust } from './types'

// No credential passes: for readers that have no resolver
export const noCredentials: CredentialTrust = { passing: async () => [] }

// The credentials the DID presents itself that resolve as trusted at the point, from the evaluator at that block
export const resolverCredentials = (db: Db, state: ApiState): CredentialTrust => ({
  async passing(point, did, vsId, allowedSchemaIds) {
    const resolver = await resolverAt(db, state, {
      height: point.height,
      timeNs: point.timeNs,
      head: point.height === state.processedHeight && state.chainAppliedHeight === state.processedHeight,
    })
    const results = await resolver.credentialsOf(did, vsId)
    return results
      .filter((r) => r.presentedBy === undefined && r.trusted === true && r.schemaId !== null)
      .filter((r) => allowedSchemaIds.includes(r.schemaId as string))
      .map((r) => ({ schemaId: r.schemaId as string }))
  },
})
