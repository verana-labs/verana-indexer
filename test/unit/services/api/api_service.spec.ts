import type { AddressInfo } from 'node:net'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { ServiceBroker } from 'moleculer'

process.env.PORT = '0'

describe('ApiService gateway skeleton', () => {
  const broker = new ServiceBroker({ logger: false })
  let port: number

  beforeAll(async () => {
    const { default: ApiService } = await import('../../../../src/services/api/api.service')
    const service = broker.createService(ApiService as any) as any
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

  test('answers an unknown route with a JSON error', async () => {
    const response = await fetch(`http://127.0.0.1:${port}/missing`)

    expect(response.status).toBe(404)
    expect(await response.json()).toMatchObject({ code: 404 })
  })
})
