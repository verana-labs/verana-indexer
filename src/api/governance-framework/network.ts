import { storedNs } from '../../modules/_values'
import { networkVersionInForce, type VersionRow, versionRowOf } from '../../modules/gf/check_acceptance'
import { atHeight, type RouteCtx } from '../framework'

type Row = Record<string, unknown>

export interface NetworkState {
  // ids of the listed versions, in version order
  ids: string[]
  deadline: bigint | null
  versions: VersionRow[]
  // the last listed version whose active_since is set
  inForce: VersionRow | null
}

// The network framework at the response block
export async function networkAt(ctx: RouteCtx): Promise<NetworkState> {
  const row = (await atHeight(ctx.db('network_governance_v as n'), ctx.view, { alias: 'n', current: true }).first(
    'n.network_governance_framework_versions',
    'n.ngf_acceptance_deadline'
  )) as Row | undefined
  if (!row) return { ids: [], deadline: null, versions: [], inForce: null }
  const ids = ((row.network_governance_framework_versions as unknown[]) ?? []).map(String)
  const rows =
    ids.length === 0
      ? []
      : ((await atHeight(ctx.db('governance_framework_version_v as v'), ctx.view, { alias: 'v', current: true })
          .whereIn('v.entry_id', ids)
          .select('v.entry_id', 'v.version', 'v.active_since', 'v.acceptance_deadline')) as Row[])
  const byId = new Map(rows.map((r) => [String(r.entry_id), versionRowOf(r.entry_id, r)]))
  const versions = ids.flatMap((id) => byId.get(id) ?? [])
  return { ids, deadline: storedNs(row.ngf_acceptance_deadline), versions, inForce: networkVersionInForce(versions) }
}
