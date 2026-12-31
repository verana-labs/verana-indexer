import { persistedFields } from '../../src/core/store/entity_table'
import type { EntityDef, Fields } from '../../src/core/types'

const BLANK: Record<string, unknown> = {
  int8: 0n,
  time: 0n,
  int4: 0,
  numeric: '0',
  bool: false,
  text: '',
  'int8[]': [],
  'text[]': [],
}

// A row with every required column set to an empty value, then `set` over it
export function blankRow(def: EntityDef, set: Fields): Fields {
  const out: Fields = {}
  if (persistedFields(def).some((f) => f.name === 'modified')) out.modified = 0n
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = BLANK[f.sql] ?? ''
  return { ...out, ...set }
}
