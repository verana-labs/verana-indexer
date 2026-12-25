// Which datasets each spec runs over
import { DATASETS, type Dataset, oracleOf, SYNTHETIC } from './_recording'

const named = (names: string[]): Dataset[] => SYNTHETIC.filter((d) => names.includes(d.name))

// The recordings of every set present, and the restart runs that remove or change entities
export const STATS_DATASETS: Dataset[] = [
  ...DATASETS,
  ...named(['restart_removed', 'genesis_bars', 'restart_bars_removed', 'roles_barred']),
]

// Datasets with at least one credential issuance or presentation record
export const hasExchanges = (ds: Dataset): boolean => {
  const o = oracleOf(ds.name, ds.files)
  return [...o.series.keys()].some(
    (k) =>
      k.startsWith('CREDENTIAL_SCHEMA:') && (o.valueAt(k, o.lastHeight)[10] > 0n || o.valueAt(k, o.lastHeight)[11] > 0n)
  )
}

// The exchange datasets, and one without, which ranks nothing
export const RANKING_DATASETS: Dataset[] = [
  ...STATS_DATASETS.filter(hasExchanges),
  ...STATS_DATASETS.filter((d) => !hasExchanges(d)).slice(0, 1),
]

// The datasets with a service entry that owns an ecosystem or holds participations
export const SNAPSHOT_DATASETS: Dataset[] = STATS_DATASETS.filter((d) => {
  const o = oracleOf(d.name, d.files)
  return o.partLives.length > 0 || o.ecoVs.size > 0
})
