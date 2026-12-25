import { encoders } from '../core/encode'
import type { FieldDef, FieldEncoder, SqlType } from '../core/types'

interface Options {
  nullable?: boolean
  column?: string
  source?: string
}

export const stored = (name: string, sql: SqlType, encode: FieldEncoder, options: Options = {}): FieldDef => ({
  name,
  kind: 'stored',
  sql,
  nullable: options.nullable ?? false,
  encode,
  ...(options.column ? { column: options.column } : {}),
  ...(options.source ? { source: options.source } : {}),
})

// Computed at read time; no column
export const derived = (name: string, source: string, encode: FieldEncoder = encoders.json): FieldDef => ({
  name,
  kind: 'derived',
  sql: 'text',
  nullable: true,
  encode,
  source,
})

// Read from the node at the response block; no column
export const proxied = (name: string, source: string): FieldDef => ({
  name,
  kind: 'proxied',
  sql: 'jsonb',
  nullable: true,
  encode: encoders.json,
  source,
})

// Block time of the entity's latest item; the item writer sets it with every item and the store keeps it
export const modifiedField = (): FieldDef => ({
  name: 'modified',
  kind: 'item',
  sql: 'time',
  nullable: false,
  encode: encoders.time('sub'),
  source: 'time of the latest item of the entity',
})
