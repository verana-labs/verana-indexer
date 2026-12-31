import { Buffer } from 'node:buffer'
import { execFileSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import * as distribution from 'cosmjs-types/cosmos/distribution/v1beta1/tx'
import { MsgCreateGroupPolicy } from 'cosmjs-types/cosmos/group/v1/tx'
import { PercentageDecisionPolicy, ThresholdDecisionPolicy } from 'cosmjs-types/cosmos/group/v1/types'
import * as mint from 'cosmjs-types/cosmos/mint/v1beta1/tx'
import * as slashing from 'cosmjs-types/cosmos/slashing/v1beta1/tx'
import * as staking from 'cosmjs-types/cosmos/staking/v1beta1/tx'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { renderDec18, renderLegacyDecs } from '../../../../src/core/decode/legacy_dec'
import { isRequestName, type Module, veranaCodecs } from '../../../../src/core/decode/verana_modules'
import { LEGACY_DEC_FIELDS } from '../../../../src/gen/legacy_dec_fields'
import { anyOf, authzExec } from './builders'

const codecs = createCodecs()
const DEC18 = /^-?[0-9]+\.[0-9]{18}$/
const encodable = new Map<string, { encode(m: never): { finish(): Uint8Array }; fromPartial(o: unknown): never }>()
for (const [url, codec] of veranaCodecs()) encodable.set(url, codec as never)
for (const mod of [distribution, mint, slashing, staking] as Module[]) {
  for (const [name, v] of Object.entries(mod)) {
    const typeUrl = (v as { typeUrl?: string } | null)?.typeUrl
    if (isRequestName(name) && typeof typeUrl === 'string') encodable.set(typeUrl, v as never)
  }
}

const decodeOf = (typeUrl: string, partial: unknown) => {
  const codec = encodable.get(typeUrl)
  if (!codec) throw new Error(`no codec ${typeUrl}`)
  return codecs.decode(anyOf(typeUrl, codec.encode(codec.fromPartial(partial)).finish())).value as Record<
    string,
    unknown
  >
}

describe('renderDec18 (L90-100)', () => {
  it.each([
    ['50000000000000000', '0.050000000000000000'],
    ['500000000000000000', '0.500000000000000000'],
    ['1000000000000000000', '1.000000000000000000'],
    ['100000000000000000000', '100.000000000000000000'],
    ['250000000000', '0.000000250000000000'],
    ['1', '0.000000000000000001'],
    ['0', '0.000000000000000000'],
    ['123456789012345678901', '123.456789012345678901'],
    ['99999999999999999999999999999999999999', '99999999999999999999.999999999999999999'],
  ])('%s becomes %s', (wire, expected) => {
    expect(renderDec18(wire)).toBe(expected)
  })

  it.each([
    ['-50000000000000000', '-0.050000000000000000'],
    ['-1000000000000000000', '-1.000000000000000000'],
    ['-1', '-0.000000000000000001'],
  ])('keeps the sign of %s', (wire, expected) => {
    expect(renderDec18(wire)).toBe(expected)
  })

  it('renders a negative zero without a sign and drops leading zeros', () => {
    expect(renderDec18('-0')).toBe('0.000000000000000000')
    expect(renderDec18('0050000000000000000')).toBe('0.050000000000000000')
  })

  it('leaves an empty string and an already decimal string as they are', () => {
    expect(renderDec18('')).toBe('')
    expect(renderDec18('0.5')).toBe('0.5')
    expect(renderDec18('abc')).toBe('abc')
  })
})

describe('renderLegacyDecs', () => {
  it('renders nested and repeated paths and passes arrays of scalars', () => {
    const json = {
      reward: [
        { denom: 'a', amount: '5' },
        { denom: 'b', amount: '1000000000000000000' },
      ],
    }
    renderLegacyDecs('/cosmos.distribution.v1beta1.DelegationDelegatorReward', json)
    expect(json.reward.map((r) => r.amount)).toEqual(['0.000000000000000005', '1.000000000000000000'])
  })

  it('leaves messages without a decimal and unknown type URLs alone', () => {
    const json = { amount: '5' }
    expect(renderLegacyDecs('/cosmos.bank.v1beta1.MsgSend', json)).toEqual({ amount: '5' })
    expect(renderLegacyDecs('/unknown.v1.Msg', json)).toEqual({ amount: '5' })
  })

  it('skips absent fields and non-string values', () => {
    expect(renderLegacyDecs('/verana.td.v1.MsgSlashTrustDeposit', { signer: 's' })).toEqual({ signer: 's' })
    expect(renderLegacyDecs('/verana.td.v1.MsgUpdateParams', { signer: 's', params: null })).toEqual({
      signer: 's',
      params: null,
    })
  })
})

describe('decoded Verana messages carry 18 fractional digits (L90-100, L958)', () => {
  it('td MsgUpdateParams: 0.05 as 18 digits, tu_peg_value_genesis 100, gas price 250000000000', () => {
    const v = decodeOf('/verana.td.v1.MsgUpdateParams', {
      signer: 's',
      params: {
        trustDepositRate: '50000000000000000',
        tuPegValueGenesis: '100000000000000000000',
        tuDecayRate: '1000000000000000',
        vuaRewardRate: '0',
        networkGasPrice: '250000000000',
        mainFiatCurrency: 'USD',
      },
      keys: ['trust_deposit_rate'],
    })
    expect(v.params).toMatchObject({
      trustDepositRate: '0.050000000000000000',
      tuPegValueGenesis: '100.000000000000000000',
      tuDecayRate: '0.001000000000000000',
      vuaRewardRate: '0.000000000000000000',
      networkGasPrice: '0.000000250000000000',
      mainFiatCurrency: 'USD',
    })
    expect(v.keys).toEqual(['trust_deposit_rate'])
  })

  it('td MsgSlashTrustDeposit percent, with the integer id untouched', () => {
    const v = decodeOf('/verana.td.v1.MsgSlashTrustDeposit', {
      signer: 's',
      corporationId: '28',
      percent: '500000000000000000',
    })
    expect(v).toMatchObject({ corporationId: '28', percent: '0.500000000000000000' })
  })

  it('ds MsgUpdateParams: budgets, uptimes and the yield rate', () => {
    const v = decodeOf('/verana.ds.v1.MsgUpdateParams', {
      signer: 's',
      params: {
        validatorNodeBudget: '1000000000000000000',
        validatorTargetUptime: '990000000000000000',
        validatorMinUptime: '900000000000000000',
        councilBudget: '2000000000000000000',
        foundationBudget: '3000000000000000000',
        vnaHolderMaxYieldRate: '0',
      },
    })
    expect(v.params).toMatchObject({
      validatorNodeBudget: '1.000000000000000000',
      validatorTargetUptime: '0.990000000000000000',
      validatorMinUptime: '0.900000000000000000',
      councilBudget: '2.000000000000000000',
      foundationBudget: '3.000000000000000000',
      vnaHolderMaxYieldRate: '0.000000000000000000',
    })
  })

  it('ac messages: percent, discounts and the reward rate', () => {
    expect(
      decodeOf('/verana.ac.v1.MsgSlashParticipationTrustDeposit', { percent: '500000000000000000', vsId: '1' })
    ).toMatchObject({ percent: '0.500000000000000000', vsId: '1' })
    expect(
      decodeOf('/verana.ac.v1.MsgValidateOnboarding', {
        issuanceFeeDiscount: '100000000000000000',
        verificationFeeDiscount: '250000000000000000',
      })
    ).toMatchObject({ issuanceFeeDiscount: '0.100000000000000000', verificationFeeDiscount: '0.250000000000000000' })
    expect(decodeOf('/verana.ac.v1.MsgStartOnboarding', { vuaRewardRate: '50000000000000000' })).toMatchObject({
      vuaRewardRate: '0.050000000000000000',
    })
  })

  it('an unset decimal stays out, as in proto JSON', () => {
    expect(decodeOf('/verana.ac.v1.MsgStartOnboarding', { corporation: 'c' })).not.toHaveProperty('vuaRewardRate')
  })

  it('renders negative and zero values', () => {
    expect(decodeOf('/verana.td.v1.MsgSlashTrustDeposit', { percent: '-500000000000000000' })).toMatchObject({
      percent: '-0.500000000000000000',
    })
    expect(decodeOf('/verana.td.v1.MsgSlashTrustDeposit', { percent: '0' })).toMatchObject({
      percent: '0.000000000000000000',
    })
  })

  it('renders a decimal inside an authz MsgExec inner message', () => {
    const codec = encodable.get('/verana.td.v1.MsgSlashTrustDeposit')
    const inner = anyOf(
      '/verana.td.v1.MsgSlashTrustDeposit',
      codec?.encode(codec.fromPartial({ percent: '1000000000000000000' })).finish() as Uint8Array
    )
    const m = codecs.decode(authzExec([inner]))
    expect((m.inner?.[0].value as { percent: string }).percent).toBe('1.000000000000000000')
  })
})

describe('decoded Cosmos SDK messages carry 18 fractional digits', () => {
  it('staking MsgCreateValidator commission rates and MsgEditValidator commission rate', () => {
    const v = decodeOf('/cosmos.staking.v1beta1.MsgCreateValidator', {
      commission: { rate: '100000000000000000', maxRate: '200000000000000000', maxChangeRate: '10000000000000000' },
      minSelfDelegation: '1',
    })
    expect(v.commission).toEqual({
      rate: '0.100000000000000000',
      maxRate: '0.200000000000000000',
      maxChangeRate: '0.010000000000000000',
    })
    expect(v.minSelfDelegation).toBe('1')
    expect(decodeOf('/cosmos.staking.v1beta1.MsgEditValidator', { commissionRate: '50000000000000000' })).toMatchObject(
      {
        commissionRate: '0.050000000000000000',
      }
    )
  })

  it('distribution, mint, slashing and staking MsgUpdateParams', () => {
    expect(
      decodeOf('/cosmos.distribution.v1beta1.MsgUpdateParams', { params: { communityTax: '20000000000000000' } }).params
    ).toMatchObject({ communityTax: '0.020000000000000000' })
    expect(
      decodeOf('/cosmos.mint.v1beta1.MsgUpdateParams', {
        params: { inflationMax: '200000000000000000', goalBonded: '670000000000000000' },
      }).params
    ).toMatchObject({ inflationMax: '0.200000000000000000', goalBonded: '0.670000000000000000' })
    expect(
      decodeOf('/cosmos.slashing.v1beta1.MsgUpdateParams', {
        params: {
          minSignedPerWindow: Buffer.from('500000000000000000'),
          slashFractionDowntime: Buffer.from('10000000000000000'),
        },
      }).params
    ).toMatchObject({ minSignedPerWindow: '0.500000000000000000', slashFractionDowntime: '0.010000000000000000' })
    expect(
      decodeOf('/cosmos.staking.v1beta1.MsgUpdateParams', { params: { minCommissionRate: '50000000000000000' } }).params
    ).toMatchObject({ minCommissionRate: '0.050000000000000000' })
  })
})

describe('x/group values keep their rendering (L100)', () => {
  const policyOf = (typeUrl: string, value: Uint8Array) =>
    codecs.decode(
      anyOf(
        MsgCreateGroupPolicy.typeUrl,
        MsgCreateGroupPolicy.encode(
          MsgCreateGroupPolicy.fromPartial({ admin: 'a', decisionPolicy: { typeUrl, value } })
        ).finish()
      )
    ).value as { decisionPolicy: Record<string, unknown> }

  it('a percentage decision policy keeps "0.5" and "1" in its unpacked value', () => {
    for (const percentage of ['0.5', '1']) {
      const packed = PercentageDecisionPolicy.encode(
        PercentageDecisionPolicy.fromPartial({ percentage, windows: { votingPeriod: { seconds: BigInt(60) } } })
      ).finish()
      const v = policyOf('/cosmos.group.v1.PercentageDecisionPolicy', packed)
      expect(v.decisionPolicy['@type']).toBe('/cosmos.group.v1.PercentageDecisionPolicy')
      expect(v.decisionPolicy.percentage).toBe(percentage)
    }
  })

  it('a threshold decision policy keeps its threshold', () => {
    const packed = ThresholdDecisionPolicy.encode(ThresholdDecisionPolicy.fromPartial({ threshold: '2' })).finish()
    const v = policyOf('/cosmos.group.v1.ThresholdDecisionPolicy', packed)
    expect(v.decisionPolicy.threshold).toBe('2')
  })

  it('no x/group message has a decimal path', () => {
    expect(Object.keys(LEGACY_DEC_FIELDS).filter((n) => n.startsWith('cosmos.group.'))).toEqual([])
  })
})

describe('the generated table covers every request message of the codecs', () => {
  const requests = Object.keys(LEGACY_DEC_FIELDS).filter((n) => /\.Msg[A-Za-z]+$/.test(n))

  it('has a codec for each request message with a decimal', () => {
    expect(requests.filter((n) => !encodable.has(`/${n}`))).toEqual([])
    expect(requests.length).toBeGreaterThan(10)
  })

  it.each(requests)('%s: every path renders as 18 digits through the real codec', (name) => {
    const paths = LEGACY_DEC_FIELDS[name]
    const partial: Record<string, unknown> = {}
    paths.forEach((p, i) => {
      const segs = p.split('.')
      let at = partial
      segs.forEach((seg, k) => {
        const key = seg.replace(/:bytes$/, '').replace(/\[\]$/, '')
        const repeated = seg.replace(/:bytes$/, '').endsWith('[]')
        const leaf = p.endsWith(':bytes') ? Buffer.from(String(i + 1)) : String(i + 1)
        if (k === segs.length - 1) at[key] = repeated ? [leaf] : leaf
        else {
          const cur = (at[key] ?? (repeated ? [{}] : {})) as Record<string, unknown> | Record<string, unknown>[]
          at[key] = cur
          at = (repeated ? (cur as Record<string, unknown>[])[0] : cur) as Record<string, unknown>
        }
      })
    })
    const value = decodeOf(`/${name}`, partial)
    paths.forEach((p, i) => {
      let nodes: unknown[] = [value]
      for (const seg of p.replace(/:bytes$/, '').split('.')) {
        const key = seg.replace(/\[\]$/, '')
        nodes = nodes.flatMap((n) => {
          const next = (n as Record<string, unknown>)[key]
          return Array.isArray(next) ? next : [next]
        })
      }
      expect(nodes).toEqual([`0.${String(i + 1).padStart(18, '0')}`])
      expect(nodes[0]).toMatch(DEC18)
    })
  })
})

const NODE_SRC = process.env.IDX5_NODE_SRC ?? ''
const generator = NODE_SRC && fs.existsSync(path.join(NODE_SRC, 'proto/verana')) ? describe : describe.skip

generator('scripts/gen-legacy-dec.mjs (needs IDX5_NODE_SRC, the node source checkout)', () => {
  const run = (out: string) =>
    execFileSync('node', [path.join(__dirname, '../../../../scripts/gen-legacy-dec.mjs'), NODE_SRC, out], {
      env: {
        ...process.env,
        NODE_COMMIT:
          fs
            .readFileSync(path.join(__dirname, '../../../../src/gen/SOURCE'), 'utf8')
            .match(/node commit: (\S+)/)?.[1] ?? '',
      },
    })

  it('is deterministic and matches the committed table', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'legacy-dec-'))
    try {
      run(path.join(dir, 'a.ts'))
      run(path.join(dir, 'b.ts'))
      const a = fs.readFileSync(path.join(dir, 'a.ts'))
      expect(a.equals(fs.readFileSync(path.join(dir, 'b.ts')))).toBe(true)
      expect(a.equals(fs.readFileSync(path.join(__dirname, '../../../../src/gen/legacy_dec_fields.ts')))).toBe(true)
    } finally {
      fs.rmSync(dir, { recursive: true, force: true })
    }
  })
})
