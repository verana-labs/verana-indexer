import { withoutM6 } from '../../../helper/m5a1_fields'
import { expectRegistryShape, type FieldRegistry, loadFieldRegistry } from '../../../helper/registry_shape'

// The registry as the methods answer it: the nested document rows are checked by hand because `documents` is an array
let registry: FieldRegistry | null = null
export function gfRegistry(): FieldRegistry {
  if (registry) return registry
  registry = new Map()
  for (const [object, rows] of loadFieldRegistry()) {
    registry.set(
      object,
      rows.filter((r) => !(object === 'GovernanceFrameworkVersion' && r.field.startsWith('documents.')))
    )
  }
  return registry
}

// The corporation also carries the M4 fields; the sponsor ones belong to another unit
const SPONSOR = ['sponsor_corporation_id', 'sponsorship_active']

export const shape = (object: string, body: unknown, optional: string[] = []): void =>
  expectRegistryShape(object, withoutM6(object, body), {
    milestone: 'M5a2',
    closed: true,
    registry: gfRegistry(),
    optional: object === 'Corporation' ? [...optional, ...SPONSOR, 'delegate_count'] : optional,
  })

export const DOCUMENT_KEYS = ['created', 'creation_fee', 'digest_sri', 'gfv_id', 'id', 'language', 'modified', 'url']

export function shapeVersion(version: { documents: Record<string, unknown>[] }): void {
  shape('GovernanceFrameworkVersion', version)
  for (const d of version.documents) expect(Object.keys(d).sort()).toEqual(DOCUMENT_KEYS)
}
