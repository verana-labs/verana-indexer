import type { Knex } from 'knex'
import { cleanText } from '../encode/sanitize'
import {
  type Db,
  type EntityDef,
  type Fields,
  type ListWhere,
  type Page,
  type Store,
  type Trx,
  toRowNumber,
  type Version,
  type WriteResult,
} from '../types'
import { columnOf, hasKeysTable, persistedFields, tableNames } from './entity_table'
import { fromDb, normalize, toDb } from './values'

type Row = Record<string, unknown>

const SQL_CAST: Record<string, string> = {
  int8: 'int8',
  time: 'numeric',
  int4: 'int4',
  numeric: 'numeric',
  bool: 'bool',
  text: 'text',
  jsonb: 'jsonb',
}

export class VersionStore implements Store {
  private readonly counters = new Map<string, number>()

  reset(): void {
    this.counters.clear()
  }

  async write(trx: Trx, def: EntityDef, entryId: number, height: number, fields: Fields): Promise<WriteResult> {
    const names = tableNames(def)
    const persisted = persistedFields(def)
    const known = new Map(persisted.map((f) => [f.name, f]))
    for (const name of Object.keys(fields)) {
      if (!known.has(name)) throw new Error(`${def.type}: unknown field "${name}"`)
    }

    const currentRow = (await trx(names.versions).where('entry_id', entryId).whereNull('valid_to').first()) as
      | Row
      | undefined
    const current = currentRow ? this.toVersion(def, currentRow) : null
    if (current && current.validFrom > height) {
      throw new Error(`${def.type} ${entryId}: write at ${height} is before its version from ${current.validFrom}`)
    }

    const base: Fields = current ? current.fields : def.deletable ? { deleted: false } : {}
    const merged: Fields = {}
    const columns: Row = {}
    for (const f of persisted) {
      const value = fields[f.name] !== undefined ? fields[f.name] : base[f.name]
      columns[columnOf(f)] = toDb(f.sql, value)
      merged[f.name] = normalize(f.sql, value)
    }

    if (current && current.validFrom === height) {
      await trx(names.versions).where({ entry_id: entryId, valid_from: height }).update(columns)
    } else {
      if (current)
        await trx(names.versions).where('entry_id', entryId).whereNull('valid_to').update({ valid_to: height })
      await trx(names.versions).insert({ entry_id: entryId, valid_from: height, valid_to: null, ...columns })
    }

    let key = String(entryId)
    if (hasKeysTable(def)) {
      key = await this.touchKey(trx, def, entryId, height, current, merged)
    }
    const version: Version = { entryId, key, validFrom: height, validTo: null, fields: merged }
    return { created: current === null, version }
  }

  private async touchKey(
    trx: Trx,
    def: EntityDef,
    entryId: number,
    height: number,
    current: Version | null,
    merged: Fields
  ): Promise<string> {
    const keys = tableNames(def).keys
    const ends = def.deletable && merged.deleted === true && current?.fields.deleted !== true
    const patch: Row = { created_height: trx.raw('COALESCE(created_height, ?)', [height]) }
    if (ends) Object.assign(patch, { live: false, ended_height: height })
    const rows = (await trx(keys).where('entry_id', entryId).update(patch).returning('key')) as { key: string }[]
    if (rows.length === 0) throw new Error(`${def.type} ${entryId}: no key row, call newEntry first`)
    return rows[0].key
  }

  async get(db: Db, def: EntityDef, entryId: number, height: number): Promise<Version | null> {
    const query = this.atHeight(db, def, height).where('v.entry_id', entryId)
    const row = (await query.first()) as Row | undefined
    return row ? this.toVersion(def, row) : null
  }

  async getMany(db: Db, def: EntityDef, entryIds: number[], height: number): Promise<Map<number, Version>> {
    const out = new Map<number, Version>()
    if (entryIds.length === 0) return out
    const rows = (await this.atHeight(db, def, height).whereIn('v.entry_id', entryIds)) as Row[]
    for (const row of rows) {
      const version = this.toVersion(def, row)
      out.set(version.entryId, version)
    }
    return out
  }

  async list(db: Db, def: EntityDef, where: ListWhere, height: number, page: Page): Promise<Version[]> {
    const known = new Map(persistedFields(def).map((f) => [f.name, f]))
    const query = this.atHeight(db, def, height)
    if (def.deletable && !where.includeDeleted) query.where('v.deleted', false)
    for (const [name, value] of Object.entries(where.equals ?? {})) {
      const f = known.get(name)
      if (!f) throw new Error(`${def.type}: unknown field "${name}"`)
      if (value === null || value === undefined) {
        query.whereNull(`v.${columnOf(f)}`)
        continue
      }
      const cast = SQL_CAST[f.sql]
      if (!cast) throw new Error(`${def.type}: equals on ${f.sql} field "${name}" is not supported`)
      query.whereRaw(`v.?? = ?::${cast}`, [columnOf(f), toDb(f.sql, value) as Knex.Value])
    }
    if (page.after !== undefined) query.where('v.entry_id', page.descending ? '<' : '>', page.after)
    const rows = (await query.orderBy('v.entry_id', page.descending ? 'desc' : 'asc').limit(page.limit)) as Row[]
    return rows.map((row) => this.toVersion(def, row))
  }

  async liveKey(db: Db, def: EntityDef, rawKey: string): Promise<number | null> {
    const key = cleanText(rawKey)
    const names = tableNames(def)
    if (!hasKeysTable(def)) {
      if (!/^\d+$/.test(key)) return null
      const entryId = Number(key)
      const row = (await db(names.versions).where('entry_id', entryId).whereNull('valid_to').first()) as Row | undefined
      if (!row || (def.deletable && row.deleted === true)) return null
      return entryId
    }
    const row = (await db(names.keys).where({ key, live: true }).first('entry_id')) as Row | undefined
    return row ? toRowNumber(row.entry_id as string) : null
  }

  async newEntry(trx: Trx, def: EntityDef, rawKey: string): Promise<number> {
    const key = cleanText(rawKey)
    if (!hasKeysTable(def)) {
      if (!/^\d+$/.test(key)) throw new Error(`${def.type}: key "${key}" is not an on-chain id`)
      return toRowNumber(key)
    }
    const names = tableNames(def)
    if ((await this.liveKey(trx, def, key)) !== null) throw new Error(`${def.type}: key "${key}" is live`)
    let next = this.counters.get(def.type)
    if (next === undefined) {
      const { rows } = await trx.raw(
        `SELECT GREATEST(COALESCE((SELECT max(entry_id) FROM ??), 0), COALESCE((SELECT max(entry_id) FROM ??), 0)) AS m`,
        [names.versions, names.keys]
      )
      next = toRowNumber(rows[0].m) + 1
    }
    this.counters.set(def.type, next + 1)
    await trx(names.keys).insert({ key, entry_id: next, live: true })
    return next
  }

  private atHeight(db: Db, def: EntityDef, height: number): Knex.QueryBuilder {
    const names = tableNames(def)
    const query = db(`${names.versions} as v`).select('v.*').where('v.valid_from', '<=', height)
    query.where((b) => b.whereNull('v.valid_to').orWhere('v.valid_to', '>', height))
    if (hasKeysTable(def)) {
      query.leftJoin(`${names.keys} as k`, 'k.entry_id', 'v.entry_id').select('k.key as __key')
    }
    return query
  }

  private toVersion(def: EntityDef, row: Row): Version {
    const fields: Fields = {}
    for (const f of persistedFields(def)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
    const entryId = toRowNumber(row.entry_id as string)
    return {
      entryId,
      key: hasKeysTable(def) ? String(row.__key ?? '') : String(entryId),
      validFrom: toRowNumber(row.valid_from as string),
      validTo: row.valid_to === null || row.valid_to === undefined ? null : toRowNumber(row.valid_to as string),
      fields,
    }
  }
}
