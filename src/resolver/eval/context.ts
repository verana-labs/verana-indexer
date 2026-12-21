import { CHECK_TABLE, type CheckTable } from './check_table'
import { type EntryMatch, groupByEntry, lookup, type RowMatch } from './matching'
import type {
  AcceptanceRow,
  AccreditationRole,
  AccreditationRow,
  AnchoringRow,
  DidMaterial,
  DigestRow,
  EcosystemRow,
  EntryRow,
  EvalContext,
  IdentifierRow,
  SchemaRow,
  StateReader,
  VtjscListing,
  VtjscRow,
} from './types'

// The reads of one request, each made once
export class EvalCx {
  private readonly memo = new Map<string, Promise<unknown>>()

  constructor(
    readonly reader: StateReader,
    readonly ctx: EvalContext,
    readonly table: CheckTable = CHECK_TABLE
  ) {}

  private once<T>(key: string, load: () => Promise<T>): Promise<T> {
    let p = this.memo.get(key)
    if (!p) {
      p = load()
      this.memo.set(key, p)
    }
    return p as Promise<T>
  }

  get time(): bigint {
    return this.ctx.time
  }

  rows(vid: string): Promise<IdentifierRow[]> {
    return this.once(`rows:${vid}`, () => this.reader.identifierRows(vid))
  }

  // The DID lookup at T
  async lookupOf(vid: string): Promise<RowMatch[]> {
    return lookup(await this.rows(vid), this.ctx.time)
  }

  async entriesOf(vid: string): Promise<EntryMatch[]> {
    return groupByEntry(await this.lookupOf(vid))
  }

  entry(vsId: string): Promise<EntryRow | null> {
    return this.once(`entry:${vsId}`, () => this.reader.entry(vsId))
  }

  schema(id: string): Promise<SchemaRow | null> {
    return this.once(`schema:${id}`, () => this.reader.schema(id))
  }

  jsonSchema(id: string): Promise<string | null> {
    return this.once(`json:${id}`, () => this.reader.jsonSchema(id))
  }

  ecosystem(id: string): Promise<EcosystemRow | null> {
    return this.once(`eco:${id}`, () => this.reader.ecosystem(id))
  }

  vtjsc(url: string): Promise<VtjscRow | null> {
    return this.once(`vtjsc:${url}`, () => this.reader.vtjsc(url))
  }

  vtjscsOf(vsId: string): Promise<VtjscListing[]> {
    return this.once(`vtjscs:${vsId}`, () => this.reader.vtjscsOf(vsId))
  }

  material(did: string): Promise<DidMaterial | null> {
    return this.once(`material:${did}`, () => this.reader.material(did))
  }

  anchorings(digest: string): Promise<AnchoringRow[]> {
    return this.once(`anch:${digest}`, () => this.reader.anchorings(digest))
  }

  digestRow(id: string): Promise<DigestRow | null> {
    return this.once(`digest:${id}`, () => this.reader.digestRow(id))
  }

  accreditation(id: string): Promise<AccreditationRow | null> {
    return this.once(`acc:${id}`, () => this.reader.accreditation(id))
  }

  accreditationsOf(vsIds: string[], schemaId: string, role: AccreditationRole): Promise<AccreditationRow[]> {
    return this.once(`accs:${vsIds.join(',')}:${schemaId}:${role}`, () =>
      this.reader.accreditationsOf(vsIds, schemaId, role)
    )
  }

  participationExcluded(vsId: string, schemaId: string, role: AccreditationRole): Promise<boolean> {
    return this.once(`pex:${vsId}:${schemaId}:${role}`, () => this.reader.participationExcluded(vsId, schemaId, role))
  }

  corporationExcluded(corporationId: string): Promise<boolean> {
    return this.once(`cex:${corporationId}`, () => this.reader.corporationExcluded(corporationId))
  }

  acceptance(ecosystemId: string, corporationId: string): Promise<AcceptanceRow> {
    return this.once(`accept:${ecosystemId}:${corporationId}`, () => this.reader.acceptance(ecosystemId, corporationId))
  }
}
