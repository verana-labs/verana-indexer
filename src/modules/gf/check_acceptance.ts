// Check Acceptance over stored rows: the ecosystem steps of GF-QRY-6 and the network rule of GF-CHECK-1
import { storedNs } from '../_values'

export interface VersionRow {
  gfvId: number
  version: number
  activeSince: bigint | null
  // the deadline kept for this version
  acceptanceDeadline: bigint | null
}

// A version row from a stored row or the fields of a version
export const versionRowOf = (id: unknown, r: Record<string, unknown>): VersionRow => ({
  gfvId: Number(id),
  version: Number(r.version),
  activeSince: storedNs(r.active_since),
  acceptanceDeadline: storedNs(r.acceptance_deadline),
})

// Behind on a version, and the deadline of its activation is ahead
export const inGrace = (behind: boolean, deadline: bigint | null, nowNs: bigint): boolean =>
  behind && deadline !== null && nowNs < deadline

export interface EcosystemRows {
  activeVersion: number
  // the ecosystem's own deadline, the fallback when its version row carries none
  acceptanceDeadline: bigint | null
  // owner of the ecosystem's `vs_id`
  controller: number | null
  // the row of `activeVersion`; null when the export held none
  versionRow: VersionRow | null
  // the acceptance of the corporation asked about
  acceptance: { id: number; version: number; accepted: bigint } | null
}

export interface EcosystemCheck {
  controllerCorporationId: number | null
  isController: boolean
  versionInForce: number
  versionInForceGfvId: number | null
  activeSince: bigint | null
  acceptanceDeadline: bigint | null
  acceptedVersion: number | null
  acceptedAt: bigint | null
  accepted: boolean
  inGrace: boolean
  passes: boolean
}

// Steps 1 to 5 of GF-QRY-6, without the bar
export function checkEcosystem(rows: EcosystemRows, corporationId: number, tNs: bigint): EcosystemCheck {
  const isController = rows.controller === corporationId
  const deadline = rows.versionRow?.acceptanceDeadline ?? rows.acceptanceDeadline
  const acc = rows.acceptance
  const accepted = acc !== null && acc.version === rows.activeVersion
  const grace = inGrace(!accepted && acc !== null, deadline, tNs)
  return {
    controllerCorporationId: rows.controller,
    isController,
    versionInForce: rows.activeVersion,
    versionInForceGfvId: rows.versionRow?.gfvId ?? null,
    activeSince: rows.versionRow?.activeSince ?? null,
    acceptanceDeadline: deadline,
    acceptedVersion: acc?.version ?? null,
    acceptedAt: acc?.accepted ?? null,
    accepted,
    inGrace: grace,
    passes: isController || accepted || grace,
  }
}

// The last listed version whose `active_since` is set
export function networkVersionInForce(versions: VersionRow[]): VersionRow | null {
  for (let i = versions.length - 1; i >= 0; i--) if (versions[i].activeSince !== null) return versions[i]
  return null
}

// A corporation is pending when what it accepted is not the version in force (with none in force, all are)
export const ngfPending = (accepted: number, inForce: VersionRow | null): boolean => accepted !== inForce?.version
