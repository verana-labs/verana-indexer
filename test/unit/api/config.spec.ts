import { describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../src/api/config'

describe('api config', () => {
  test('B15 A9 the announced block interval comes from BLOCK_INTERVAL_MS, default 6000', () => {
    expect(apiConfig({}).blockIntervalMs).toBe(6000)
    expect(apiConfig({ BLOCK_INTERVAL_MS: '2500' }).blockIntervalMs).toBe(2500)
    expect(apiConfig({ BLOCK_INTERVAL_MS: 'x' }).blockIntervalMs).toBe(6000)
    expect(apiConfig({ BLOCK_INTERVAL_MS: '0' }).blockIntervalMs).toBe(6000)
  })

  test('the poll of the node and the retry waits come from NODE_POLL_INTERVAL_MS, apart from the announced interval', () => {
    expect(apiConfig({}).pollIntervalMs).toBe(1000)
    expect(apiConfig({ NODE_POLL_INTERVAL_MS: '250' }).pollIntervalMs).toBe(250)
    expect(apiConfig({ NODE_POLL_INTERVAL_MS: 'x' }).pollIntervalMs).toBe(1000)
    expect(apiConfig({ BLOCK_INTERVAL_MS: '2500' }).pollIntervalMs).toBe(1000)
    expect(apiConfig({ NODE_POLL_INTERVAL_MS: '250' }).blockIntervalMs).toBe(6000)
  })

  test('spec point 12 the request deadline defaults to 10 s; the read pool, body and query limits have defaults', () => {
    const c = apiConfig({})
    expect([c.requestTimeoutMs, c.maxQueryBytes, c.maxBodyBytes, c.stateCacheMs]).toEqual([
      10_000, 16_384, 8_388_608, 1000,
    ])
    expect(c.readPoolMax).toBe(32)
    expect(apiConfig({ API_REQUEST_TIMEOUT_MS: '250', API_READ_POOL_MAX: '3' })).toMatchObject({
      requestTimeoutMs: 250,
      readPoolMax: 3,
    })
  })

  test('B17 CORS follows the existing settings', () => {
    expect(apiConfig({}).cors).toEqual({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'] })
    expect(apiConfig({ CORS_ENABLED: 'false' }).cors).toBeUndefined()
    expect(apiConfig({ CORS_ORIGINS: 'https://a.org' }).cors?.origin).toEqual(['https://a.org'])
  })

  test('A5 W12 the WebSocket limits have defaults and read the environment', () => {
    expect(apiConfig({}).ws).toEqual({
      maxMessageBytes: 8 * 1024 * 1024,
      maxBufferedBytes: 8 * 1024 * 1024,
      backpressureWindowMs: 10_000,
      maxConnections: 10_000,
      pingIntervalMs: 30_000,
      subscribeTimeoutMs: 30_000,
      closeGraceMs: 5000,
    })
    expect(apiConfig({ API_MAX_BODY_BYTES: '1000', WS_MAX_MESSAGE_BYTES: '2000' })).toMatchObject({
      maxBodyBytes: 1000,
      ws: { maxMessageBytes: 2000 },
    })
    expect(
      apiConfig({ WS_MAX_BUFFERED_BYTES: '1024', WS_BACKPRESSURE_WINDOW_MS: '50', WS_MAX_CONNECTIONS: '3' }).ws
    ).toMatchObject({ maxBufferedBytes: 1024, backpressureWindowMs: 50, maxConnections: 3 })
  })

  test('overrides win', () => {
    expect(apiConfig({}, { requestTimeoutMs: 5 }).requestTimeoutMs).toBe(5)
  })
})
