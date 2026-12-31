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
