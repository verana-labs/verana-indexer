import { type Db, type Store, toNs } from '../../core/types'
import { storedNs } from '../_values'
import { CORPORATION } from '../co/entities'
import { ECOSYSTEM } from '../ec/entities'
import { VERIFIABLE_SERVICE } from '../vs/entities'
import { checkEcosystem, type EcosystemCheck, type EcosystemRows, versionRowOf } from './check_acceptance'
import { ECOSYSTEM_ACCEPTANCE, GOVERNANCE_FRAMEWORK_VERSION } from './entities'

// Rows of an ecosystem at block `height` for one corporation; null when the ecosystem does not exist then
export async function loadEcosystemRows(
  store: Store,
  db: Db,
  ecosystemId: number,
  corporationId: number,
  height: number
): Promise<EcosystemRows | null> {
  const ecosystem = await store.get(db, ECOSYSTEM, ecosystemId, height)
  if (!ecosystem) return null
  const owner = await store.get(db, VERIFIABLE_SERVICE, Number(ecosystem.fields.vs_id), height)
  const activeVersion = Number(ecosystem.fields.active_version)
  const [version] = await store.list(
    db,
    GOVERNANCE_FRAMEWORK_VERSION,
    { equals: { ecosystem_id: ecosystemId, version: activeVersion } },
    height,
    { limit: 1 }
  )
  const entry = await store.liveKey(db, ECOSYSTEM_ACCEPTANCE, `${ecosystemId}/${corporationId}`)
  const acceptance = entry === null ? null : await store.get(db, ECOSYSTEM_ACCEPTANCE, entry, height)
  return {
    activeVersion,
    acceptanceDeadline: storedNs(ecosystem.fields.acceptance_deadline),
    controller: owner ? Number(owner.fields.corporation_id) : null,
    versionRow: version ? versionRowOf(version.fields.id, version.fields) : null,
    acceptance: acceptance
      ? {
          id: acceptance.entryId,
          version: Number(acceptance.fields.version),
          accepted: toNs(acceptance.fields.accepted as bigint),
        }
      : null,
  }
}

// Check Acceptance of a corporation for an ecosystem at time `tNs` on the rows of block `height`; null if absent
export async function checkAcceptance(
  store: Store,
  db: Db,
  ecosystemId: number,
  corporationId: number,
  tNs: bigint,
  height: number
): Promise<EcosystemCheck | null> {
  if (!(await store.get(db, CORPORATION, corporationId, height))) return null
  const rows = await loadEcosystemRows(store, db, ecosystemId, corporationId, height)
  return rows ? checkEcosystem(rows, corporationId, tNs) : null
}
