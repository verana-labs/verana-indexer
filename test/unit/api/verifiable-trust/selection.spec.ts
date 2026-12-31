import { describe, expect, test } from '@jest/globals'
import { select } from '../../../../src/api/verifiable-trust/selection'
import type { Selector, VtView } from '../../../../src/api/verifiable-trust/types'

interface World {
  matches: Record<string, string[]>
  vids: Record<string, string[]>
  children: Record<string, string[]>
  corporations?: Record<string, string[]>
}

const view = (w: World): VtView =>
  ({
    resolver: {
      cx: { entriesOf: async (did: string) => (w.matches[did] ?? []).map((vsId) => ({ vsId })), rows: async () => [] },
    },
    reads: {
      vidsOf: async (vs: string) => w.vids[vs] ?? [],
      entriesOfCorporation: async (id: string) => w.corporations?.[id] ?? [],
    },
    sel: { childEntries: async (vsIds: string[]) => vsIds.flatMap((v) => w.children[v] ?? []) },
  }) as unknown as VtView

const pairsOf = async (prev: World, cur: World, selector: Selector): Promise<string[]> =>
  (await select(view(prev), view(cur), selector)).pairs().map((p) => `${p.vsId}|${p.did}`)

// Entry 9 is below validator entry 5 at the block before only, and rotates from did:old to did:new at the block
const before: World = {
  matches: { 'did:validator': ['5'], 'did:old': ['9'] },
  vids: { '5': ['did:validator'], '9': ['did:old'] },
  children: { '5': ['9'] },
}
const at: World = {
  matches: { 'did:validator': ['5'], 'did:old': ['9'], 'did:new': ['9'] },
  vids: { '5': ['did:validator'], '9': ['did:old', 'did:new'] },
  children: {},
}

describe('selection of the stream', () => {
  test('an entry that the one hop adds at the block before brings its pairs at the block', async () => {
    expect(await pairsOf(before, at, { dids: ['did:validator'] })).toEqual([
      '5|did:validator',
      '9|did:new',
      '9|did:old',
    ])
  })

  test('an entry that the corporation owns at the block before brings its pairs at the block', async () => {
    const owned = { ...before, corporations: { '1': ['9'] }, children: {} }
    const moved = { ...at, corporations: { '1': [] } }
    expect(await pairsOf(owned, moved, { corporationId: '1' })).toEqual(['9|did:new', '9|did:old'])
  })

  test('the one hop below the entries of a corporation is read at both blocks', async () => {
    const owned = { ...before, corporations: { '1': ['5'] } }
    const moved = { ...at, corporations: { '1': ['5'] } }
    expect(await pairsOf(owned, moved, { corporationId: '1' })).toEqual(['5|did:validator', '9|did:new', '9|did:old'])
  })
})
