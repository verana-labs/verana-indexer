import { describe, expect, test } from '@jest/globals'
import {
  allow,
  decide,
  durationNs,
  emptyTally,
  optionName,
  parsePolicy,
  tallyVotes,
} from '../../../../src/modules/group/policy'

const SEC = BigInt(1_000_000_000)
const threshold = (value: string, voting = '300s', minExec = '0s') =>
  parsePolicy({
    '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
    threshold: value,
    windows: { voting_period: voting, min_execution_period: minExec },
  })
const percentage = (value: string) =>
  parsePolicy({
    '@type': '/cosmos.group.v1.PercentageDecisionPolicy',
    percentage: value,
    windows: { voting_period: '30s', min_execution_period: '10s' },
  })
const tally = (yes: string, no = '0', abstain = '0', veto = '0') => ({
  yes_count: yes,
  no_count: no,
  abstain_count: abstain,
  no_with_veto_count: veto,
})

describe('durations and decision policies (G3, G27)', () => {
  test('durations of the node rendering, and of a decoded message', () => {
    expect(durationNs('300s')).toBe(300n * SEC)
    expect(durationNs('1.500s')).toBe(1_500_000_000n)
    expect(durationNs('0s')).toBe(0n)
    expect(durationNs({ seconds: '10', nanos: 5 })).toBe(10n * SEC + 5n)
    expect(durationNs(null)).toBe(0n)
    expect(() => durationNs('soon')).toThrow(RangeError)
  })

  test('both policy types, with camel case keys of a decoded message', () => {
    expect(threshold('2', '20s', '5s')).toEqual({
      kind: 'threshold',
      value: '2',
      votingPeriodNs: 20n * SEC,
      minExecutionPeriodNs: 5n * SEC,
    })
    expect(percentage('0.6666')).toMatchObject({ kind: 'percentage', value: '0.6666', minExecutionPeriodNs: 10n * SEC })
    expect(
      parsePolicy({
        '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
        threshold: '3',
        windows: { votingPeriod: { seconds: '7', nanos: 0 }, minExecutionPeriod: { seconds: '0', nanos: 0 } },
      }).votingPeriodNs
    ).toBe(7n * SEC)
    expect(() => parsePolicy({ '@type': '/x.Other', windows: {} })).toThrow(RangeError)
  })
})

describe('votes and the tally (G16, G24)', () => {
  test('options by name or number; unspecified is refused', () => {
    expect(optionName(1)).toBe('VOTE_OPTION_YES')
    expect(optionName('VOTE_OPTION_NO_WITH_VETO')).toBe('VOTE_OPTION_NO_WITH_VETO')
    expect(() => optionName(0)).toThrow(RangeError)
    expect(() => optionName('VOTE_OPTION_MAYBE')).toThrow(RangeError)
  })

  test('a vote is counted with its weight, a vote of a non-member is skipped', () => {
    expect(
      tallyVotes([
        { option: 'VOTE_OPTION_YES', weight: '1' },
        { option: 'VOTE_OPTION_YES', weight: '2.5' },
        { option: 'VOTE_OPTION_NO', weight: '1' },
        { option: 'VOTE_OPTION_ABSTAIN', weight: null },
        { option: 'VOTE_OPTION_NO_WITH_VETO', weight: '3' },
      ])
    ).toEqual({ yes_count: '3.5', abstain_count: '0', no_count: '1', no_with_veto_count: '3' })
    expect(tallyVotes([])).toEqual(emptyTally())
  })
})

describe('Allow (G13, G19)', () => {
  test('threshold: accepted and final at the threshold', () => {
    expect(allow(threshold('2'), tally('2'), '3')).toEqual({ allow: true, final: true })
    expect(allow(threshold('2'), tally('1'), '3')).toEqual({ allow: false, final: false })
  })

  test('threshold: rejected and final once the threshold cannot be reached', () => {
    expect(allow(threshold('2'), tally('0', '2'), '3')).toEqual({ allow: false, final: true })
    expect(allow(threshold('2'), tally('1', '2'), '3')).toEqual({ allow: false, final: true })
  })

  test('threshold above the total weight is capped by it', () => {
    expect(allow(threshold('5'), tally('3'), '3')).toEqual({ allow: true, final: true })
  })

  test('percentage compares the rounded quotient', () => {
    expect(allow(percentage('0.5'), tally('1'), '2')).toEqual({ allow: true, final: true })
    expect(allow(percentage('0.6666'), tally('1'), '2')).toEqual({ allow: false, final: false })
    expect(allow(percentage('0.6666'), tally('2'), '3')).toEqual({ allow: true, final: true })
    expect(allow(percentage('0.6666'), tally('0', '2'), '3')).toEqual({ allow: false, final: true })
  })

  test('percentage of an empty group is never accepted', () => {
    expect(allow(percentage('0.5'), tally('0'), '0')).toEqual({ allow: false, final: true })
  })

  test('a percentage of one third at 34 digits', () => {
    const third = `0.${'3'.repeat(34)}`
    expect(allow(percentage(third), tally('1'), '3')).toEqual({ allow: true, final: true })
    expect(allow(percentage(`0.${'3'.repeat(33)}4`), tally('1'), '3').allow).toBe(false)
  })
})

describe('decision of a submitted proposal (G19)', () => {
  test('threshold: required is the smaller of threshold and total weight', () => {
    expect(decide(threshold('2'), tally('1'), '3')).toEqual({
      required_yes_weight: '2',
      missing_yes_weight: '1',
      can_still_pass: true,
    })
    expect(decide(threshold('5'), tally('1'), '3')).toMatchObject({ required_yes_weight: '3', missing_yes_weight: '2' })
  })

  test('missing is "0" once the required weight is reached', () => {
    expect(decide(threshold('2'), tally('2'), '3').missing_yes_weight).toBe('0')
  })

  test('percentage: required is the product, in the apd rendering', () => {
    expect(decide(percentage('0.6666'), tally('1'), '2')).toEqual({
      required_yes_weight: '1.3332',
      missing_yes_weight: '0.3332',
      can_still_pass: true,
    })
    expect(decide(percentage('0.5'), tally('0'), '2').required_yes_weight).toBe('1.0')
  })

  test('percentage of an empty group has no required weight', () => {
    expect(decide(percentage('0.5'), tally('0'), '0')).toEqual({
      required_yes_weight: null,
      missing_yes_weight: null,
      can_still_pass: false,
    })
  })

  test('can_still_pass is false once the no votes make the threshold unreachable', () => {
    expect(decide(threshold('2'), tally('0', '2'), '3').can_still_pass).toBe(false)
    expect(decide(threshold('2'), tally('0', '1'), '3').can_still_pass).toBe(true)
  })
})
