import type { Transport, TransportResponse } from '../../../../src/core/proxy/transport'

export interface Call {
  url: string
  height: string | undefined
}

export type Handler = (call: Call, signal?: AbortSignal) => TransportResponse | Promise<TransportResponse>

export function fakeTransport(handler: Handler): { transport: Transport; calls: Call[] } {
  const calls: Call[] = []
  const transport: Transport = async (url, init) => {
    const call = { url, height: init.headers['x-cosmos-block-height'] }
    calls.push(call)
    return handler(call, init.signal)
  }
  return { transport, calls }
}

export const json = (body: unknown, status = 200): TransportResponse => ({ status, body: JSON.stringify(body) })

export const never = () => new Promise<TransportResponse>(() => {})

export const BASE = 'http://node'
export const segmentFor = (height: number) => (height >= 1 ? { chainId: 'c1', initialHeight: 1 } : undefined)
