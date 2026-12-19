// biome-ignore-all lint/suspicious/noExplicitAny: rows of any table
// Direct writes to the database of a suite, each with its undo, so a scenario can change the state the recording left and
// the next one starts from the recording again.
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../../src/knexfile'

export const sqlOf = (database: string): Knex => {
  const config = getConfigForEnv('test')
  return knexFactory({
    ...config,
    connection: { ...(config.connection as object), database },
    pool: { min: 0, max: 2 },
  })
}

export const json = (v: unknown): string => JSON.stringify(v)

// Nanoseconds since the epoch, as the stored times are
export const FAR = '4102444800000000000'

export class Seeds {
  private undo: Array<() => Promise<void>> = []

  // `height` is the block the rows are read at: the version live there is the one written
  constructor(
    readonly db: Knex,
    readonly height: number
  ) {}

  private live(table: string, where: Record<string, unknown>): Knex.QueryBuilder {
    const { valid_to: _ignored, ...rest } = where
    return this.db(table)
      .where(rest)
      .where('valid_from', '<=', String(this.height))
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(this.height)))
  }

  // Set columns of the live rows of a table keyed (entry_id, valid_from)
  async patch(table: string, where: Record<string, unknown>, set: Record<string, unknown>): Promise<void> {
    const before = (await this.live(table, where).select(this.db.raw('row_to_json(??)::text AS j', [table]))).map(
      (r: any) => JSON.parse(r.j)
    )
    if (before.length === 0) throw new Error(`no row of ${table} for ${JSON.stringify(where)}`)
    await this.live(table, where).update(set)
    this.undo.push(async () => {
      for (const row of before)
        for (const col of Object.keys(set))
          await this.db.raw(
            'UPDATE ?? SET ?? = (json_populate_record(NULL::??, ?::json)).?? WHERE entry_id = ? AND valid_from = ?',
            [table, col, table, JSON.stringify(row), col, row.entry_id, row.valid_from]
          )
    })
  }

  // The live rows that match `where` when there are some, else a new row with the id `entryId`
  async upsert(
    table: string,
    where: Record<string, unknown>,
    set: Record<string, unknown>,
    entryId: string,
    row: Record<string, unknown>
  ) {
    const live = await this.live(table, where).first()
    if (live) return this.patch(table, where, set)
    return this.insert(table, { entry_id: entryId, valid_from: '1', ...row, ...where, ...set }, [
      'entry_id',
      'valid_from',
    ])
  }

  async insert(table: string, row: Record<string, unknown>, key: string[]): Promise<void> {
    await this.db(table).insert(row)
    this.undo.push(async () => {
      await this.db(table)
        .where(Object.fromEntries(key.map((k) => [k, row[k]])))
        .delete()
    })
  }

  async reset(): Promise<void> {
    const steps = this.undo.reverse()
    this.undo = []
    for (const step of steps) await step()
  }
}
