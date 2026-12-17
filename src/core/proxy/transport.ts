export interface TransportInit {
  headers: Record<string, string>
  signal?: AbortSignal
}

export interface TransportResponse {
  status: number
  body: string
}

export type Transport = (url: string, init: TransportInit) => Promise<TransportResponse>

export const fetchTransport: Transport = async (url, init) => {
  const res = await fetch(url, { method: 'GET', headers: init.headers, signal: init.signal })
  return { status: res.status, body: await res.text() }
}

export class TimeoutError extends Error {
  constructor(readonly ms: number) {
    super(`timed out after ${ms} ms`)
    this.name = 'TimeoutError'
  }
}

// runs the transport with a hard timeout, also for transports that ignore the signal
export async function callWithTimeout(
  transport: Transport,
  url: string,
  headers: Record<string, string>,
  timeoutMs: number
): Promise<TransportResponse> {
  const controller = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort()
      reject(new TimeoutError(timeoutMs))
    }, timeoutMs)
  })
  try {
    return await Promise.race([transport(url, { headers, signal: controller.signal }), timeout])
  } finally {
    clearTimeout(timer)
  }
}
