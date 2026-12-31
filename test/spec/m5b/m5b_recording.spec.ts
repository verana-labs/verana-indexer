// What the recordings exercise for M5b: the states, the creation paths, the roles of the seeded entries, the flips that
// need no event and the exclusions. The m5b recording and its synthetic runs are guarded by their folders.

import { flipOf, WITH_AC, worldsOf, worldsOfFiles } from './_fixture'
import { DATASETS, M5B_SYNTHETIC } from './_recording'

jest.setTimeout(300_000)

interface Seen {
  states: Set<string>
  paths: Set<string>
  roles: Set<string>
  genesisRoles: Set<string>
  ticks: Set<string>
}

function coverage(wd: ReturnType<typeof worldsOf>): Seen {
  const { w, d } = wd
  const seen: Seen = {
    states: new Set(),
    paths: new Set(),
    roles: new Set(),
    genesisRoles: new Set(),
    ticks: new Set(),
  }
  const heights = [...new Set([...w.changeHeights, ...flipOf(wd), w.lastHeight])].sort((a, b) => a - b)
  let prev = new Map<string, string>()
  for (const h of heights) {
    const cur = new Map<string, string>()
    for (const v of d.views(h)) {
      seen.states.add(v.state)
      seen.paths.add(v.creation_path)
      seen.roles.add(v.st.role)
      if (v.row.genesis) seen.genesisRoles.add(`${v.st.role}:${v.creation_path}`)
      cur.set(v.id, v.state)
      const p = prev.get(v.id)
      if (p !== undefined && p !== v.state) seen.ticks.add(`${p}>${v.state}`)
    }
    prev = cur
  }
  return seen
}

describe('the recordings exercise the states and paths of M5b', () => {
  const sets = WITH_AC()

  it.each(sets.map((s) => [s.name, s] as const))('%s: what it holds', (_, ds) => {
    const seen = coverage(worldsOf(ds))
    process.stdout.write(
      `${ds.name}: states=${[...seen.states].sort()} paths=${[...seen.paths].sort()} roles=${[...seen.roles].sort()} transitions=${[...seen.ticks].sort()}\n`
    )
    expect(seen.states.size).toBeGreaterThan(0)
  })

  const m5b = DATASETS.find((d) => d.name === 'm5b')
  const live = m5b ? it : it.skip
  live('m5b: the states, creation paths and transitions of the scenario run are all present', () => {
    const seen = coverage(worldsOf(m5b as (typeof DATASETS)[number]))
    for (const s of ['PENDING', 'FUTURE', 'ACTIVE', 'EXPIRED', 'BARRED', 'SLASHED']) expect(seen.states).toContain(s)
    for (const p of ['ROOT', 'SELF_CREATED', 'ONBOARDING']) expect(seen.paths).toContain(p)
    for (const t of ['FUTURE>ACTIVE', 'ACTIVE>BARRED', 'BARRED>ACTIVE', 'ACTIVE>EXPIRED'])
      expect(seen.ticks).toContain(t)
  })

  const syn =
    M5B_SYNTHETIC.length > 0 ? describe.each(M5B_SYNTHETIC) : describe.skip.each([{ name: 'none', files: [] }])
  syn('m5b synthetic $name', (s) => {
    it('seeds entries of every role, among them HOLDER and VERIFIER_GRANTOR, with a creation path', () => {
      const seen = coverage(worldsOfFiles(`m5b-syn-${s.name}`, s.files))
      for (const r of ['HOLDER', 'VERIFIER_GRANTOR']) expect(seen.roles).toContain(r)
      expect([...seen.genesisRoles].filter((x) => x.startsWith('HOLDER')).length).toBeGreaterThan(0)
      expect([...seen.genesisRoles].filter((x) => x.startsWith('VERIFIER_GRANTOR')).length).toBeGreaterThan(0)
    })
  })
})
