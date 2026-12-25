import type { Knex } from 'knex'
import { encoders } from '../../core/encode'
import { type Db, type EntityDef, type FieldDef, type Fields, networkRouting, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'
import { EPOCH_EXTENSION } from '../ds/epoch_extension'

export const EPOCH_TYPE = 'EPOCH'

// What the ds payout adds to the Epoch object. The type EPOCH is defined once, here: the extension is the ds side of
// it, in a file of the ds module. `fields` are read-time values (the Epoch table is the td one), `join` fills them for
// the epochs of a page at the response block, `epochsWithStatus` selects the epochs of a payout status, and `part` is
// the def the ds events write their own EPOCH items and rows with (type EPOCH, a table of its own, not registered).
export interface EpochExtension {
  fields: FieldDef[]
  // values of the extension fields by epoch number
  join(db: Db, epochs: number[], height: number): Promise<Map<number, Fields>>
  // the payout statuses the filter accepts; none until the payout is built
  statuses: readonly string[]
  // a query that selects the epoch numbers of a status at the block
  epochsWithStatus?(db: Db, status: string, height: number): Knex.QueryBuilder
  part?: EntityDef
}

// Epochs are network scope
export const epochRoute: RouteHook = () => networkRouting()

const TD_FIELDS: FieldDef[] = [
  stored('epoch', 'int8', encoders.int64, { source: 'td close_epoch epoch' }),
  stored('closed_height', 'int8', encoders.int64, { source: 'block of the close' }),
  stored('closed_at', 'time', encoders.time('sub'), { source: 'block time of the close' }),
  stored('tu_peg_value', 'numeric', encoders.dec18, { source: 'td close_epoch tu_peg_value' }),
  stored('tu_decay_rate', 'numeric', encoders.dec18, { source: 'td close_epoch tu_decay_rate' }),
  stored('applied_tu_decay_rate', 'numeric', encoders.dec18, {
    nullable: true,
    source: 'td close_epoch applied_tu_decay_rate, null when absent',
  }),
  stored('network_gas_price_native', 'numeric', encoders.dec18, { source: 'td close_epoch network_gas_price_native' }),
  stored('network_gas_price_native_target', 'numeric', encoders.dec18, {
    nullable: true,
    source: 'td close_epoch network_gas_price_native_target, null on error',
  }),
  stored('network_gas_price_error', 'text', encoders.text, {
    nullable: true,
    source: 'td close_epoch network_gas_price_error, null when absent',
  }),
  stored('payout_error', 'text', encoders.text, {
    nullable: true,
    source: 'td close_epoch payout_error, null when absent',
  }),
  derived('starts', 'epoch_origin + epoch x epoch_length, as the node computes it'),
  derived('ends', 'epoch_origin + (epoch + 1) x epoch_length, as the node computes it'),
]

const READ_TIME = new Set(['derived', 'proxied'])

// The Epoch row, keyed by the epoch number (its entry id): created by the td `close_epoch` of that epoch, never
// changed, never deleted. The extension's fields are read-time only, so the table does not depend on it.
export function buildEpochDef(extension: EpochExtension): EntityDef {
  for (const f of extension.fields) {
    if (!READ_TIME.has(f.kind)) throw new Error(`EPOCH extension field ${f.name} is stored: only read-time fields`)
    if (TD_FIELDS.some((t) => t.name === f.name)) throw new Error(`EPOCH extension field ${f.name} is a td field`)
  }
  const part = extension.part
  if (part && (part.type !== EPOCH_TYPE || part.table === 'epoch'))
    throw new Error('EPOCH extension part must be of type EPOCH with a table of its own')
  return {
    type: EPOCH_TYPE,
    table: 'epoch',
    key: { kind: 'chain_id', parts: ['epoch'], reusable: false },
    deletable: false,
    fields: [...TD_FIELDS, ...extension.fields],
    route: epochRoute,
  }
}

export const EPOCH: EntityDef = buildEpochDef(EPOCH_EXTENSION)

// The extension values of the epochs of a page, by epoch number; empty without an extension
export const epochExtras = (db: Db, epochs: number[], height: number, extension: EpochExtension = EPOCH_EXTENSION) =>
  epochs.length === 0 ? Promise.resolve(new Map<number, Fields>()) : extension.join(db, epochs, height)
