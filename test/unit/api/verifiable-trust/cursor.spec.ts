import { describe, expect, test } from '@jest/globals'
import { didsParams, listIndexedDids } from '../../../../src/api/verifiable-trust/dids'
import { listPresented, presentedParams } from '../../../../src/api/verifiable-trust/presented'
import type { DidRow, VtPorts } from '../../../../src/api/verifiable-trust/types'
import { createResolver } from '../../../../src/resolver/eval'
import { contextOf, readerOf } from '../../../helper/m8_seams'
import { baseline, DID, HEAD, point } from '../../../spec/m8/_world'

const cursorParser = (defs: { name: string; parse: (raw: string) => unknown }[]) => {
  const parse = defs.find((d) => d.name === 'cursor')?.parse
  if (!parse) throw new Error('no cursor parameter')
  return parse
}

const didsOf = (n: number): string[] =>
  Array.from({ length: n }, (_, i) => `did:web:service-${String(i).padStart(5, '0')}.demos.testnet.verana.network`)

const rowsPorts = (list: string[]): VtPorts =>
  ({
    indexedDids: async (_h: number, _s: unknown, _m: unknown, after: { vsId: string } | null, limit: number) =>
      Array.from({ length: limit }, (_, i): DidRow => {
        const vsId = String(Number(after?.vsId ?? 0) + i + 1)
        return {
          did: list[i % list.length],
          vsId,
          corporationId: '1',
          match: 'CURRENT',
          transitionUntil: null,
          acquired: 5,
        }
      }),
  }) as unknown as VtPorts

describe('List Indexed DIDs cursor', () => {
  test('its length does not grow with the request and the parameter takes it back', async () => {
    const lengths: number[] = []
    for (const n of [1, 60, 1001, 10_000]) {
      const list = didsOf(n)
      const page = (await listIndexedDids(rowsPorts(list), { dids: list, limit: 10 }, 100)) as { nextCursor: string }
      lengths.push(page.nextCursor.length)
      expect(cursorParser(didsParams())(page.nextCursor)).toBe(page.nextCursor)
    }
    expect(new Set(lengths).size).toBe(1)
  })

  test('a cursor of another request is refused', async () => {
    const list = didsOf(3)
    const page = (await listIndexedDids(rowsPorts(list), { dids: list, limit: 1 }, 100)) as { nextCursor: string }
    await expect(
      listIndexedDids(rowsPorts(list), { dids: list.slice(1), limit: 1, cursor: page.nextCursor }, 100)
    ).rejects.toMatchObject({ status: 400 })
    await expect(
      listIndexedDids(rowsPorts(list), { dids: list, limit: 1, cursor: page.nextCursor }, 100)
    ).resolves.toBeDefined()
  })

  test('a cursor that is empty or too long is refused for what it is', () => {
    const parse = cursorParser(didsParams())
    expect(() => parse('')).toThrow('must not be empty')
    expect(() => parse('a'.repeat(4097))).toThrow('at most 4096 characters')
  })
})

describe('List Presented Credentials cursor', () => {
  const ports = (): VtPorts => {
    const p = point(baseline())
    const entries = [
      { did: DID.a, vsId: '2' },
      { did: DID.b, vsId: '3' },
    ]
    const view = {
      resolver: createResolver(readerOf(p), contextOf(p)),
      sel: {
        presentingEntries: async (_ids: string[], after?: string | null) =>
          entries.filter((e) => after === null || after === undefined || Number(e.vsId) > Number(after)),
        schemasByDigest: async () => [],
      },
    }
    return { viewAt: async () => view } as unknown as VtPorts
  }

  test('its length does not grow with the request and the parameter takes it back', async () => {
    const lengths: number[] = []
    for (const n of [1, 500, 5000]) {
      const ecosystemIds = ['1', ...Array.from({ length: n - 1 }, (_, i) => String(1000 + i))]
      const page = (await listPresented(ports(), { schemaIds: ['1'], ecosystemIds, limit: 1 }, HEAD)) as {
        nextCursor: string
      }
      lengths.push(page.nextCursor.length)
      expect(cursorParser(presentedParams())(page.nextCursor)).toBe(page.nextCursor)
    }
    expect(new Set(lengths).size).toBe(1)
  })

  test('a cursor of another request is refused and its own gives the next page', async () => {
    const first = (await listPresented(ports(), { schemaIds: ['1'], limit: 1 }, HEAD)) as {
      items: { vsId: string }[]
      nextCursor: string
    }
    const same = (await listPresented(ports(), { schemaIds: ['1'], limit: 1, cursor: first.nextCursor }, HEAD)) as {
      items: { vsId: string }[]
    }
    expect({ first: first.items.map((i) => i.vsId), next: same.items.map((i) => i.vsId) }).toEqual({
      first: ['2'],
      next: ['3'],
    })
    await expect(
      listPresented(ports(), { schemaIds: ['1'], ecosystemIds: ['1'], limit: 1, cursor: first.nextCursor }, HEAD)
    ).rejects.toMatchObject({ status: 400 })
  })
})
