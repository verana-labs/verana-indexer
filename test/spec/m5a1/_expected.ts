// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected response objects at a height, built from the model and the joins the responses read.
import { M5B_SERVED } from '../../helper/m5a1_fields'
import { type Fx, vsAt } from './_fixture'
import type { AcRow, Ledger, PtdRow, World } from './_model'
import { decOut } from './_recording'

export interface Ex {
  [k: string]: any
}

export interface Joins {
  vid(vs: string): string
  eco(schema: string): string
}

export async function joinsAt(fx: Fx, h: number, schemas: string[]): Promise<Joins> {
  const vs = await vsAt(fx, h)
  const { ecoOfSchema } = await import('./_fixture')
  const eco = new Map<string, string>()
  for (const s of new Set(schemas)) eco.set(s, await ecoOfSchema(fx, s))
  return { vid: (id) => vs.get(id)?.vid, eco: (s) => eco.get(s) as string }
}

export function summary(w: World, r: PtdRow, h: number, j: Joins): Ex {
  const l = r.ledger.at(h) as Ledger
  return {
    vs_id: r.vs,
    schema_id: r.schema,
    role: r.role,
    corporation_id: w.ownerOf(r.vs),
    ecosystem_id: j.eco(r.schema),
    tu: decOut(l.tu),
    fiat_cost: decOut(l.fiat),
    // the peg of the block is a M5a2 model value: only its form is checked here
    fiat_value: expect.stringMatching(/^[0-9]+\.[0-9]{18}$/),
    unrepaid_slash: decOut(l.slash),
    unrepaid_fiat: decOut(l.unrepaidFiat),
    slash_count: l.count,
    excluded: l.excluded,
    barred: l.slash > 0n || l.excluded,
    accreditation_ids: r.ids.at(h),
    ...w.markerAt(r.end, h),
  }
}

export function ptdJson(w: World, r: PtdRow, h: number, j: Joins): Ex {
  // the derived fields of the object are checked in full by the M5a2 suite: here they are present
  const derived = [
    'last_slashed',
    'last_slashed_height',
    'last_repaid',
    'last_repaid_height',
    'slashed_tu',
    'slashed_fiat',
    'repaid_tu',
    'repaid_fiat',
    'corporation_barred',
    'ecosystem_barred',
    'repay_amount',
  ]
  return {
    id: undefined,
    ...summary(w, r, h, j),
    vid: j.vid(r.vs),
    ...Object.fromEntries(derived.map((k) => [k, undefined])),
  }
}

export function acJson(w: World, r: AcRow, h: number, j: Joins): Ex {
  const st = w.stateOf(r, h)
  const v = w.rowOf(st.validator_accreditation_id)
  const vst = v ? w.stateOf(v, h) : null
  const part = w.ptdOf(st.vs_id, st.schema_id, st.role, h)
  return {
    ...st,
    vid: j.vid(st.vs_id),
    corporation_id: w.ownerOf(st.vs_id),
    ecosystem_id: j.eco(st.schema_id),
    validator_vs_id: vst ? vst.vs_id : null,
    validator_corporation_id: vst ? w.ownerOf(vst.vs_id) : null,
    modified: w.lastItemTime('ACCREDITATION', r.id, h),
    adjusted: w.lastItemTime('ACCREDITATION', r.id, h, 'set_accreditation_effective_until'),
    ...w.markerAt(r.end, h),
    participation: part ? summary(w, part, h, j) : null,
  }
}

// An object against the expected one: a key whose expectation is undefined is only present, `id` of a deposit is not compared
export function expectLike(actual: any, want: Ex, where = '', skip: string[] = []): void {
  const exp: Ex = {}
  const got: Ex = {}
  for (const [k, v] of Object.entries(want)) {
    if (skip.includes(k)) continue
    if (v === undefined) {
      expect({ k, present: k in actual }).toEqual({ k, present: true })
      continue
    }
    exp[k] = v
    got[k] = actual[k]
  }
  expect({ where, ...got }).toEqual({ where, ...exp })
  // fields later milestones serve on the objects of this model
  const served = [
    'issued',
    'verified',
    'accreditation_state',
    'renewal_pending',
    'active',
    'recognized',
    'excluded_above',
    'barred',
    'creation_path',
    'corporation_available_actions',
    'validator_available_actions',
    'controller_available_actions',
    'resolved_names',
    'trust_data',
    ...(M5B_SERVED.Accreditation ?? []),
  ]
  expect(
    Object.keys(actual)
      .filter((k) => !served.includes(k) || k in want)
      .sort()
  ).toEqual(Object.keys(want).sort())
}
