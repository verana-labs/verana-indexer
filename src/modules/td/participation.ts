import { encoders } from '../../core/encode'
import { compositeKey, type EntityDef, type Fields, type RouteHook } from '../../core/types'
import { derived, stored } from '../_fields'
import { asNumber } from '../_values'
import { idList } from '../cs/entities'
import { ecosystemLinks } from '../ec/entities'

export const PARTICIPATION_TRUST_DEPOSIT_TYPE = 'PARTICIPATION_TRUST_DEPOSIT'

// The key of a participation: (vs_id, schema_id, role)
export interface ParticipationRef {
  vsId: number
  schemaId: number
  role: string
}

// `<vs_id>/<schema_id>/<role>`, the entity key of the deposit items and the key of the key map
export const participationKey = (ref: ParticipationRef): string => compositeKey(ref.vsId, ref.schemaId, ref.role)

// The zero state of a deposit that was just created: no ledger, no entries
export const emptyDepositFields = (ref: ParticipationRef): Fields => ({
  vs_id: ref.vsId,
  schema_id: ref.schemaId,
  role: ref.role,
  tu: '0',
  fiat_cost: '0',
  unrepaid_slash: '0',
  unrepaid_fiat: '0',
  slash_count: 0,
  excluded: false,
  accreditation_ids: [],
})

// The entry that holds the deposit, with its owner
export const participationRoute: RouteHook = (ctx, entry) =>
  ecosystemLinks(ctx, [asNumber(entry.fields.vs_id)], entry.validFrom)

// TD-QRY-4/-5 object. The key is reusable: a deposit created again after EMPTIED is a new row with a new entry id,
// which is the row `id`. `corporation_id` and `ecosystem_id` are joins, never changed. The ledger columns are held
// from M5a1 so the emptiness test can run, and served from M5a2.
export const PARTICIPATION_TRUST_DEPOSIT: EntityDef = {
  type: PARTICIPATION_TRUST_DEPOSIT_TYPE,
  table: 'participation_trust_deposit',
  key: { kind: 'composite', parts: ['vs_id', 'schema_id', 'role'], reusable: true },
  deletable: true,
  seeded: true,
  fields: [
    stored('vs_id', 'int8', encoders.int64, { source: 'event vs_id; genesis vs_id' }),
    stored('schema_id', 'int8', encoders.int64, { source: 'event schema_id' }),
    stored('role', 'text', encoders.text, { source: 'event role, AccreditationRole name' }),
    stored('tu', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation; mint, slash, repay' }),
    stored('fiat_cost', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation' }),
    stored('unrepaid_slash', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation' }),
    stored('unrepaid_fiat', 'numeric', encoders.dec18, { source: 'ledger, 0 at creation' }),
    stored('slash_count', 'int4', encoders.int32, { source: 'ledger, 0 at creation' }),
    stored('excluded', 'bool', encoders.bool, { source: 'set_participation_exclusion; false at creation' }),
    stored('accreditation_ids', 'int8[]', idList, {
      source:
        'entries of the participation in chain order; start_onboarding, create_root, self_create add, ends remove',
    }),
    derived('id', 'entry id of the row'),
    derived('vid', 'vid of vs_id at the response block'),
    derived('corporation_id', 'owner of vs_id'),
    derived('ecosystem_id', 'ecosystem of schema_id'),
  ],
  route: participationRoute,
}
