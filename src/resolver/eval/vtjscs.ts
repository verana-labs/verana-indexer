// The VTJSC records an Ecosystem DID lists in `evidence.vtjscs` (IDX-VT-EVAL-12). Which records are listed is the one
// predicate `qualifiesForListing`; every caller goes through it.

// One stored version of a VTJSC record: what a fetch left
export interface RecordVersion {
  // the schema its `vpr:` reference names; null when no copy was in force
  schemaId: string | null
  signerDid: string | null
  // its proof verified at that fetch
  proofValid: boolean | null
}

export interface ListingWorld {
  // the ecosystem a schema belongs to
  ecosystemOf(schemaId: string): string | null
  // every identifier the ecosystem's entry, or a former entry of it, is or was known by
  identifiersOf(ecosystemId: string): ReadonlySet<string>
}

// A copy that names a schema of the ecosystem, with an issuer that is or was an identifier of its entry or of a former
// entry, and a proof that verified at its fetch. The block of the first such copy is stored per ecosystem at the fetch
export function qualifiesForListing(version: RecordVersion, ecosystemId: string, world: ListingWorld): boolean {
  return (
    version.schemaId !== null &&
    world.ecosystemOf(version.schemaId) === ecosystemId &&
    version.proofValid === true &&
    version.signerDid !== null &&
    world.identifiersOf(ecosystemId).has(version.signerDid)
  )
}
