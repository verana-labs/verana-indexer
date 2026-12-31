// The model of each dataset, built once per test file

import { World } from './_model'
import { type Dataset, loadChain } from './_recording'

const cache = new Map<string, World>()

export function worldOf(ds: Dataset): World {
  let w = cache.get(ds.name)
  if (!w) {
    w = new World(ds.files.map((f) => loadChain(f)))
    cache.set(ds.name, w)
  }
  return w
}
