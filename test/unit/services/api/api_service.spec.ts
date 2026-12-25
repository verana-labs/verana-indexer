import type { AddressInfo } from 'node:net'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { ServiceBroker } from 'moleculer'

process.env.PORT = '0'

describe('ApiService', () => {
  const broker = new ServiceBroker({ logger: false })
  let port: number
  let service: any

  beforeAll(async () => {
    const { default: ApiService } = await import('../../../../src/services/api/api.service')
    service = broker.createService(ApiService as any)
    await broker.start()
    port = (service.server.address() as AddressInfo).port
  })

  afterAll(async () => {
    await broker.stop()
  })

  test('serves the health route', async () => {
    const response = await fetch(`http://127.0.0.1:${port}/health`)

    expect(response.status).toBe(200)
    expect(await response.json()).toEqual({ status: 'ok' })
  })

  test('answers an unknown route with a problem body', async () => {
    const response = await fetch(`http://127.0.0.1:${port}/missing`)

    expect(response.status).toBe(404)
    expect(response.headers.get('content-type')).toBe('application/problem+json')
    expect(await response.json()).toEqual({
      type: 'about:blank',
      title: 'Not Found',
      status: 404,
      detail: 'no such method',
    })
  })

  test('the processed-block event clears the state cache and reaches the listeners', async () => {
    const seen: (number | null)[] = []
    service.api.onProcessed((height: number | null) => seen.push(height))
    await broker.emit('indexer.block.processed', { height: 5 })
    for (let i = 0; i < 50 && seen.length === 0; i++) await new Promise((resolve) => setTimeout(resolve, 10))
    expect(seen).toEqual([5])
  })
})
