import net from 'node:net'

type Statement = 'BEGIN;' | 'COMMIT;'
type Cut = { sql: Statement; nth: number; mode: 'before' | 'after-ack' }

// A TCP relay in front of PostgreSQL that cuts one connection at the n-th BEGIN or COMMIT it sees: before the server
// gets the statement, or after the server answered it and before the client gets the answer
export class Relay {
  private server: net.Server | null = null
  private readonly pairs = new Set<{ c: net.Socket; s: net.Socket }>()
  private readonly seen = new Map<Statement, number>()
  private cuts: Cut[] = []
  port = 0

  constructor(private readonly target: { host: string; port: number }) {}

  cut(sql: Statement, nth: number, mode: Cut['mode']): void {
    this.cuts.push({ sql, nth, mode })
  }

  async listen(): Promise<void> {
    const server = net.createServer((c) => {
      const s = net.connect(this.target.port, this.target.host)
      const pair = { c, s }
      this.pairs.add(pair)
      let dropAnswer = false
      const end = () => {
        c.destroy()
        s.destroy()
        this.pairs.delete(pair)
      }
      c.on('data', (chunk) => {
        const sql = chunk[0] === 0x51 ? (chunk.subarray(5, chunk.length - 1).toString() as Statement) : null
        if (sql === 'BEGIN;' || sql === 'COMMIT;') {
          const n = (this.seen.get(sql) ?? 0) + 1
          this.seen.set(sql, n)
          const cut = this.cuts.find((x) => x.sql === sql && x.nth === n)
          if (cut?.mode === 'before') return end()
          if (cut?.mode === 'after-ack') dropAnswer = true
        }
        s.write(chunk)
      })
      s.on('data', (chunk) => {
        if (dropAnswer) return end()
        c.write(chunk)
      })
      for (const socket of [c, s]) {
        socket.on('error', end)
        socket.on('close', end)
      }
    })
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject)
      server.listen(0, '127.0.0.1', () => resolve())
    })
    this.server = server
    this.port = (server.address() as net.AddressInfo).port
  }

  async close(): Promise<void> {
    for (const { c, s } of this.pairs) {
      c.destroy()
      s.destroy()
    }
    this.pairs.clear()
    const server = this.server
    this.server = null
    if (server) await new Promise<void>((resolve) => server.close(() => resolve()))
  }
}
