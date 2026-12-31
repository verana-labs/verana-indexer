import { promises as dns } from 'node:dns'

export type ResolvedAddress = { address: string; family: 4 | 6 }
export type NameResolver = (hostname: string, signal: AbortSignal) => Promise<ResolvedAddress[]>

// The lookup of the system, which reads the hosts file: for the names of a local test network
export const systemNames: NameResolver = async (hostname) => {
  const found = await dns.lookup(hostname, { all: true, verbatim: true })
  return found.map((f) => ({ address: f.address, family: f.family === 6 ? 6 : 4 }))
}

// The name servers of the system, asked without a thread: a name that never answers holds nothing once `signal` aborts
export const publicNames = (servers?: string[]): NameResolver => {
  return async (hostname, signal) => {
    const resolver = new dns.Resolver({ timeout: 2000, tries: 2 })
    if (servers) resolver.setServers(servers)
    const cancel = () => resolver.cancel()
    signal.addEventListener('abort', cancel, { once: true })
    try {
      const [v4, v6] = await Promise.allSettled([resolver.resolve4(hostname), resolver.resolve6(hostname)])
      if (v4.status === 'rejected' && v6.status === 'rejected') throw v4.reason
      const of = (r: PromiseSettledResult<string[]>, family: 4 | 6): ResolvedAddress[] =>
        r.status === 'fulfilled' ? r.value.map((address) => ({ address, family })) : []
      return [...of(v4, 4), ...of(v6, 6)]
    } finally {
      signal.removeEventListener('abort', cancel)
    }
  }
}
