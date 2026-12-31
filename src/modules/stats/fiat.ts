import { writeMetricRows } from '../../core/metrics/metric_set'
import type { Trx } from '../../core/types'
import { scaledOf } from '../td/decimal'
import { pegInForce } from '../td/epoch_state'

const SCALE = BigInt(10) ** BigInt(18)

// `tu` times the peg, both integers of 10^-18, rounded down to 10^-18 with big integers
export const fiatOf = (tuScaled: bigint, pegScaled: bigint): bigint => (tuScaled * pegScaled) / SCALE

const currentOf = async (trx: Trx, metric: string): Promise<bigint> => {
  const row = (await trx('entity_metric_current')
    .where({ kind: 'GLOBAL', id: '0', metric })
    .first(trx.raw('value::text AS value'))) as { value: string } | undefined
  return row ? BigInt(row.value) : BigInt(0)
}

// Writes the delta of the network `fiat_value` at `height` when the product of the network `tu` and the peg in force after
// the block differs from the stored value; nothing otherwise. Returns the delta written.
export async function syncFiatValue(trx: Trx, height: number): Promise<bigint> {
  const peg = await pegInForce(trx, height)
  if (peg === null) return BigInt(0)
  const next = fiatOf(await currentOf(trx, 'tu'), scaledOf(peg))
  const delta = next - (await currentOf(trx, 'fiat_value'))
  if (delta === BigInt(0)) return delta
  await writeMetricRows(trx, height, [{ ref: { kind: 'GLOBAL', id: 0, metric: 'fiat_value' }, delta }])
  return delta
}
