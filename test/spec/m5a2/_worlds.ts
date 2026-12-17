// The model of each dataset, built once per test file
import { World } from './_model'
import { DATASETS, type Dataset, loadChain } from './_recording'

const cache = new Map<string, World>()

export function worldOf(ds: Dataset): World {
  let w = cache.get(ds.name)
  if (!w) {
    w = new World(ds.files.map((f) => loadChain(f)))
    cache.set(ds.name, w)
  }
  return w
}

// The datasets that hold accreditations, and those that hold none
export const WITH_AC = (): Dataset[] => DATASETS.filter((d) => worldOf(d).ac.size > 0)
export const WITHOUT_AC = (): Dataset[] => DATASETS.filter((d) => worldOf(d).ac.size === 0)
export const WITH_PTD = (): Dataset[] => DATASETS.filter((d) => worldOf(d).ptd.length > 0)

// The datasets that hold a trust deposit, an epoch close, a bar, a mint or a sanction
export const WITH_TD = (): Dataset[] => DATASETS.filter((d) => worldOf(d).td.size > 0)
export const WITH_EPOCH = (): Dataset[] => DATASETS.filter((d) => worldOf(d).epochs.length > 0)
export const WITH_BARS = (): Dataset[] => DATASETS.filter((d) => worldOf(d).bars.length > 0)
export const WITH_MINTS = (): Dataset[] => DATASETS.filter((d) => worldOf(d).mints.length > 0)
export const WITH_SANCTIONS = (): Dataset[] => DATASETS.filter((d) => worldOf(d).sanctions.length > 0)
