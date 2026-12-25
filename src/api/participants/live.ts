import type { View } from '../framework'

// A SQL fragment and the values it binds, in order
export interface Sql {
  text: string
  bindings: (string | number)[]
}

// The row of an entry table in force at the response block
export const inForce = (view: View, alias: string): Sql =>
  view.current
    ? { text: `${alias}.valid_to IS NULL`, bindings: [] }
    : {
        text: `${alias}.valid_from <= ? AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ?)`,
        bindings: [view.height, view.height],
      }

// A condition on the schema or the service of a held pair, written for the alias of one branch
type On = (alias: string) => Sql

const branch = (view: View, table: string, alias: string, on: On): Sql => {
  const at = inForce(view, alias)
  const cond = on(alias)
  return {
    text: `SELECT ${alias}.vs_id, ${alias}.schema_id FROM ${table} ${alias} WHERE ${at.text} AND ${alias}.deleted = false AND ${cond.text}`,
    bindings: [...at.bindings, ...cond.bindings],
  }
}

// (vs_id, schema_id) of the live accreditations and deposits that meet `on`, applied inside each branch for the indexes
function heldPairs(view: View, on: On): Sql {
  const a = branch(view, 'accreditation_v', 'a', on)
  const p = branch(view, 'participation_trust_deposit_v', 'p', on)
  return { text: `${a.text} UNION ${p.text}`, bindings: [...a.bindings, ...p.bindings] }
}

const schemaIs =
  (schemaId: bigint): On =>
  (alias) => ({ text: `${alias}.schema_id = ?`, bindings: [schemaId.toString()] })

export const schemaIn =
  (view: View, ecosystemIds: string[]): On =>
  (alias) => {
    const c = inForce(view, 'c')
    return {
      text: `${alias}.schema_id IN (SELECT c.entry_id FROM credential_schema_v c WHERE ${c.text} AND c.ecosystem_id IN (${ecosystemIds.map(() => '?').join(', ')}))`,
      bindings: [...c.bindings, ...ecosystemIds],
    }
  }

const ownedBy =
  (view: View, corporationId: bigint): On =>
  (alias) => {
    const s = inForce(view, 's')
    return {
      text: `${alias}.vs_id IN (SELECT s.entry_id FROM verifiable_service_v s WHERE ${s.text} AND s.corporation_id = ?)`,
      bindings: [...s.bindings, corporationId.toString()],
    }
  }

// The entry named by `column` holds a live accreditation
export function accredited(view: View, column: string): Sql {
  const a = inForce(view, 'a')
  return {
    text: `EXISTS (SELECT 1 FROM accreditation_v a WHERE a.vs_id = ${column} AND ${a.text} AND a.deleted = false)`,
    bindings: a.bindings,
  }
}

// Entries with a live participation or a live accreditation under a schema
export function entriesUnderSchema(view: View, schemaId: bigint): Sql {
  const held = heldPairs(view, schemaIs(schemaId))
  return { text: `SELECT h.vs_id FROM (${held.text}) h`, bindings: held.bindings }
}

// Entries with a live participation or a live accreditation under a schema of an ecosystem
export function entriesUnderEcosystem(view: View, ecosystemId: bigint): Sql {
  const held = heldPairs(view, schemaIn(view, [ecosystemId.toString()]))
  return { text: `SELECT h.vs_id FROM (${held.text}) h`, bindings: held.bindings }
}

// The `vs_id` of an ecosystem
export function ecosystemEntry(view: View, ecosystemId: bigint): Sql {
  const e = inForce(view, 'e')
  return {
    text: `SELECT e.vs_id FROM ecosystem_v e WHERE e.entry_id = ? AND ${e.text}`,
    bindings: [ecosystemId.toString(), ...e.bindings],
  }
}

// Schemas under which a corporation holds a live accreditation or a live participation deposit
export function schemasOfCorporation(view: View, corporationId: bigint): Sql {
  const held = heldPairs(view, ownedBy(view, corporationId))
  return { text: `SELECT h.schema_id FROM (${held.text}) h`, bindings: held.bindings }
}

// Ecosystems with a schema under which a corporation holds a live accreditation or a live participation deposit
export function ecosystemsOfCorporation(view: View, corporationId: bigint): Sql {
  const schemas = schemasOfCorporation(view, corporationId)
  const c = inForce(view, 'c')
  return {
    text: `SELECT c.ecosystem_id FROM credential_schema_v c WHERE ${c.text} AND c.entry_id IN (${schemas.text})`,
    bindings: [...c.bindings, ...schemas.bindings],
  }
}

// (ecosystem_id, vs_id) of the live accreditations and deposits under the ecosystems; the schema join is inside each
// branch so a branch carries two columns, and a pair held by both branches is deduplicated by the caller
function heldInEcosystems(view: View, ecosystemIds: string[]): Sql {
  const branch = (table: string, alias: string): Sql => {
    const at = inForce(view, alias)
    const c = inForce(view, 'c')
    return {
      text:
        `SELECT c.ecosystem_id, ${alias}.vs_id FROM ${table} ${alias}` +
        ` JOIN credential_schema_v c ON c.entry_id = ${alias}.schema_id AND ${c.text}` +
        ` AND c.ecosystem_id IN (${ecosystemIds.map(() => '?').join(', ')})` +
        ` WHERE ${at.text} AND ${alias}.deleted = false`,
      bindings: [...c.bindings, ...ecosystemIds, ...at.bindings],
    }
  }
  const a = branch('accreditation_v', 'a')
  const p = branch('participation_trust_deposit_v', 'p')
  return { text: `${a.text} UNION ALL ${p.text}`, bindings: [...a.bindings, ...p.bindings] }
}

// (ecosystem_id, corporation_id) of the parties of the ecosystems, the controller left out
export function partiesOfEcosystems(view: View, ecosystemIds: string[]): Sql {
  const held = heldInEcosystems(view, ecosystemIds)
  const [s, e, k] = ['s', 'e', 'k'].map((alias) => inForce(view, alias))
  return {
    text:
      `SELECT DISTINCT h.ecosystem_id, s.corporation_id FROM (${held.text}) h` +
      ` JOIN verifiable_service_v s ON s.entry_id = h.vs_id AND ${s.text}` +
      ` JOIN ecosystem_v e ON e.entry_id = h.ecosystem_id AND ${e.text}` +
      ` JOIN verifiable_service_v k ON k.entry_id = e.vs_id AND ${k.text}` +
      ' WHERE s.corporation_id <> k.corporation_id',
    bindings: [...held.bindings, ...s.bindings, ...e.bindings, ...k.bindings],
  }
}
