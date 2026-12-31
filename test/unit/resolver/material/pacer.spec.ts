import { expect, test } from '@jest/globals'
import { pace } from '../../../../src/resolver/material/pacer'

const busy = (ms: number): void => {
  const until = performance.now() + ms
  while (performance.now() < until);
}

test('of many verifications that wait, one goes on per turn of the event loop', async () => {
  let turn = 0
  let running = true
  const count = (): void => {
    turn++
    if (running) setImmediate(count)
  }
  setImmediate(count)
  const turns: number[] = []
  busy(20)
  await Promise.all(
    Array.from({ length: 30 }, async () => {
      await pace()
      turns.push(turn)
      busy(16)
    })
  )
  running = false
  expect(new Set(turns).size).toBe(30)
})
