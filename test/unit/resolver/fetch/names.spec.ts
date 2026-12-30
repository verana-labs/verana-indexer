import { Buffer } from 'node:buffer'
import { createSocket, type Socket } from 'node:dgram'
import type { AddressInfo } from 'node:net'
import { afterEach, describe, expect, test } from '@jest/globals'
import { publicNames } from '../../../../src/resolver/fetch/names'

// A name server on the loopback: names under `dead.` get no answer, the others the records given
const open: Socket[] = []
afterEach(() => {
  for (const s of open.splice(0)) s.close()
})

const A = 1
const AAAA = 28

async function nameServer(records: Record<string, { [A]?: string; [AAAA]?: string }>): Promise<string[]> {
  const socket = createSocket('udp4')
  open.push(socket)
  socket.on('message', (query, peer) => {
    const labels: string[] = []
    let at = 12
    while (query[at] !== 0) {
      labels.push(query.toString('latin1', at + 1, at + 1 + query[at]))
      at += query[at] + 1
    }
    const type = query.readUInt16BE(at + 1)
    const question = query.subarray(12, at + 5)
    const name = labels.join('.').toLowerCase()
    if (name.startsWith('dead.')) return
    const value = records[name]?.[type as typeof A | typeof AAAA]
    const data =
      value === undefined ? null : type === A ? Buffer.from(value.split('.').map(Number)) : Buffer.from(value, 'hex')
    const header = Buffer.alloc(12)
    query.copy(header, 0, 0, 2)
    header.writeUInt16BE(records[name] ? 0x8180 : 0x8183, 2)
    header.writeUInt16BE(1, 4)
    header.writeUInt16BE(data ? 1 : 0, 6)
    const answer = data
      ? Buffer.concat([Buffer.from([0xc0, 0x0c, 0, type, 0, 1, 0, 0, 0, 60, 0, data.length]), data])
      : Buffer.alloc(0)
    socket.send(Buffer.concat([header, question, answer]), peer.port, peer.address)
  })
  await new Promise<void>((resolve) => socket.bind(0, '127.0.0.1', resolve))
  return [`127.0.0.1:${(socket.address() as AddressInfo).port}`]
}

describe('publicNames', () => {
  const V6 = '20014860486000000000000000008888'

  test('the addresses of both families, and of the one the name has', async () => {
    const ask = publicNames(
      await nameServer({ 'both.test': { [A]: '8.8.8.8', [AAAA]: V6 }, 'four.test': { [A]: '8.8.4.4' } })
    )
    const { signal } = new AbortController()
    expect(await ask('both.test', signal)).toEqual([
      { address: '8.8.8.8', family: 4 },
      { address: '2001:4860:4860::8888', family: 6 },
    ])
    expect(await ask('four.test', signal)).toEqual([{ address: '8.8.4.4', family: 4 }])
  })

  test('a name that does not exist fails', async () => {
    await expect(publicNames(await nameServer({}))('none.test', new AbortController().signal)).rejects.toThrow()
  })

  test('names that never answer end with their signal and delay no other name', async () => {
    const ask = publicNames(await nameServer({ 'live.test': { [A]: '8.8.8.8' } }))
    const abort = new AbortController()
    // the socket of the name server holds the queries of about 100 names on Linux
    const dead = Array.from({ length: 50 }, (_, i) => ask(`dead.${i}.test`, abort.signal).catch(() => 'failed'))
    const since = performance.now()
    expect(await ask('live.test', new AbortController().signal)).toEqual([{ address: '8.8.8.8', family: 4 }])
    expect(performance.now() - since).toBeLessThan(1500)
    abort.abort()
    expect(new Set(await Promise.all(dead))).toEqual(new Set(['failed']))
    expect(performance.now() - since).toBeLessThan(1900)
  })
})
