import { fieldOf } from '../../core/encode/fields'
import { type Dec, decAdd, decCmp, decIsZero, decMin, decMul, decQuo, decSub, decText, decZero, parseDec } from './dec'

export const THRESHOLD_TYPE = '/cosmos.group.v1.ThresholdDecisionPolicy'
export const PERCENTAGE_TYPE = '/cosmos.group.v1.PercentageDecisionPolicy'

const NS = BigInt(1_000_000_000)

export interface TallyResult {
  yes_count: string
  abstain_count: string
  no_count: string
  no_with_veto_count: string
}

export const emptyTally = (): TallyResult => ({
  yes_count: '0',
  abstain_count: '0',
  no_count: '0',
  no_with_veto_count: '0',
})

export type VoteOption = 'VOTE_OPTION_YES' | 'VOTE_OPTION_ABSTAIN' | 'VOTE_OPTION_NO' | 'VOTE_OPTION_NO_WITH_VETO'

const OPTION_NAMES = [
  'VOTE_OPTION_UNSPECIFIED',
  'VOTE_OPTION_YES',
  'VOTE_OPTION_ABSTAIN',
  'VOTE_OPTION_NO',
  'VOTE_OPTION_NO_WITH_VETO',
]

// A vote option as the decoder gives it: the name or its number
export function optionName(value: unknown): VoteOption {
  const name = typeof value === 'number' ? OPTION_NAMES[value] : typeof value === 'string' ? value : undefined
  if (!name || name === 'VOTE_OPTION_UNSPECIFIED' || !OPTION_NAMES.includes(name)) {
    throw new RangeError(`unknown vote option: ${String(value)}`)
  }
  return name as VoteOption
}

const COUNT_OF: Record<VoteOption, keyof TallyResult> = {
  VOTE_OPTION_YES: 'yes_count',
  VOTE_OPTION_ABSTAIN: 'abstain_count',
  VOTE_OPTION_NO: 'no_count',
  VOTE_OPTION_NO_WITH_VETO: 'no_with_veto_count',
}

// The tally of votes with the weight each voter has (null: not a member, the vote is skipped)
export function tallyVotes(votes: { option: VoteOption; weight: string | null }[]): TallyResult {
  const sums: Record<keyof TallyResult, Dec> = {
    yes_count: decZero(),
    abstain_count: decZero(),
    no_count: decZero(),
    no_with_veto_count: decZero(),
  }
  for (const v of votes) {
    if (v.weight === null) continue
    const key = COUNT_OF[v.option]
    sums[key] = decAdd(sums[key], parseDec(v.weight))
  }
  return {
    yes_count: decText(sums.yes_count),
    abstain_count: decText(sums.abstain_count),
    no_count: decText(sums.no_count),
    no_with_veto_count: decText(sums.no_with_veto_count),
  }
}

export function totalCounts(t: TallyResult): Dec {
  return [t.yes_count, t.no_count, t.abstain_count, t.no_with_veto_count]
    .map(parseDec)
    .reduce((a, b) => decAdd(a, b), decZero())
}

export interface DecisionPolicy {
  kind: 'threshold' | 'percentage'
  // threshold or percentage, as written
  value: string
  votingPeriodNs: bigint
  minExecutionPeriodNs: bigint
}

// `3600s`, `1.500s`, a `{seconds, nanos}` object
export function durationNs(value: unknown): bigint {
  if (value === null || value === undefined) return BigInt(0)
  if (typeof value === 'string') {
    const m = /^(-?)(\d+)(?:\.(\d{1,9}))?s$/.exec(value)
    if (!m) throw new RangeError(`not a duration: "${value}"`)
    const ns = BigInt(m[2]) * NS + BigInt((m[3] ?? '').padEnd(9, '0') || '0')
    return m[1] === '-' ? -ns : ns
  }
  const seconds = fieldOf(value, 'seconds')
  const nanos = fieldOf(value, 'nanos')
  return BigInt(String(seconds ?? 0)) * NS + BigInt(Number(nanos ?? 0))
}

// The decision policy in proto JSON (`@type`, `threshold` or `percentage`, `windows`)
export function parsePolicy(json: unknown): DecisionPolicy {
  const type = fieldOf(json, '@type')
  const windows = fieldOf(json, 'windows')
  const common = {
    votingPeriodNs: durationNs(fieldOf(windows, 'voting_period')),
    minExecutionPeriodNs: durationNs(fieldOf(windows, 'min_execution_period')),
  }
  if (type === THRESHOLD_TYPE) return { kind: 'threshold', value: String(fieldOf(json, 'threshold')), ...common }
  if (type === PERCENTAGE_TYPE) return { kind: 'percentage', value: String(fieldOf(json, 'percentage')), ...common }
  throw new RangeError(`unknown decision policy: ${String(type)}`)
}

export interface Allowed {
  allow: boolean
  final: boolean
}

// x/group's Allow
export function allow(policy: DecisionPolicy, tally: TallyResult, totalWeight: string): Allowed {
  const total = parseDec(totalWeight)
  const yes = parseDec(tally.yes_count)
  const value = parseDec(policy.value)
  if (policy.kind === 'threshold') {
    const real = decMin(value, total)
    if (decCmp(yes, real) >= 0) return { allow: true, final: true }
    const undecided = decSub(total, totalCounts(tally))
    return decCmp(decAdd(yes, undecided), real) < 0 ? { allow: false, final: true } : { allow: false, final: false }
  }
  if (decIsZero(total)) return { allow: false, final: true }
  if (decCmp(decQuo(yes, total), value) >= 0) return { allow: true, final: true }
  const undecided = decSub(total, totalCounts(tally))
  return decCmp(decQuo(decAdd(yes, undecided), total), value) < 0
    ? { allow: false, final: true }
    : { allow: false, final: false }
}

export interface Decision {
  required_yes_weight: string | null
  missing_yes_weight: string | null
  can_still_pass: boolean
}

export function decide(policy: DecisionPolicy, tally: TallyResult, totalWeight: string): Decision {
  const total = parseDec(totalWeight)
  const yes = parseDec(tally.yes_count)
  let required: Dec | null
  if (policy.kind === 'threshold') required = decMin(parseDec(policy.value), total)
  else required = decIsZero(total) ? null : decMul(parseDec(policy.value), total)
  // everyone not counted yet votes yes
  let undecided = decSub(total, totalCounts(tally))
  if (undecided.coef < BigInt(0)) undecided = decZero()
  const best: TallyResult = { ...tally, yes_count: decText(decAdd(yes, undecided)) }
  return {
    required_yes_weight: required === null ? null : decText(required),
    missing_yes_weight: required === null ? null : decCmp(yes, required) >= 0 ? '0' : decText(decSub(required, yes)),
    can_still_pass: allow(policy, best, totalWeight).allow,
  }
}
