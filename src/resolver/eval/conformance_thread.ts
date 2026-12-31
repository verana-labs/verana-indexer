// The credential against its `json_schema`, without holding up the process: [TR-3] bounds the work by the sizes of the
// two and sets no limit of time, so what can take long runs on a thread of its own.
import path from 'node:path'
import { Worker } from 'node:worker_threads'
import { defaultLayout } from '../../core/registry'
import { type Conformance, conforms } from './conformance'

// The length of the schema times that of the credential up to which a check runs in place
const IN_PLACE = 8 * 1024 * 1024

interface Check {
  schema: string
  credential: string
  resolve(result: Conformance): void
  reject(error: Error): void
}

let thread: Worker | null = null
let last = 0
// in the order in which the thread takes them
const waiting = new Map<number, Check>()
// one check for all who ask for the same
const running = new Map<string, Promise<Conformance>>()

function start(): Worker {
  const sources = path.dirname(defaultLayout().dir)
  const worker = new Worker(path.join(sources, 'resolver', 'eval', 'conformance_worker.mjs'))
  worker.on('message', ({ id, ...result }: Conformance & { id: number }) => {
    waiting.get(id)?.resolve(result)
    waiting.delete(id)
    // an idle thread does not hold the process
    if (waiting.size === 0) worker.unref()
  })
  const ended = (error: Error): void => {
    if (thread !== worker) return
    thread = null
    const [ran, ...others] = waiting.values()
    waiting.clear()
    ran?.reject(error)
    // the others had no part in it
    for (const check of others) {
      try {
        post(check)
      } catch (failure) {
        check.reject(failure as Error)
      }
    }
  }
  worker.on('error', ended)
  worker.on('exit', (code) => ended(new Error(`the conformance thread ended with code ${code}`)))
  return worker
}

function post(check: Check): void {
  thread ??= start()
  const id = ++last
  waiting.set(id, check)
  thread.ref()
  thread.postMessage({ id, schema: check.schema, credential: check.credential })
}

const ask = (schema: string, credential: string): Promise<Conformance> =>
  new Promise((resolve, reject) => post({ schema, credential, resolve, reject }))

// `identity` is the digest of the credential
export async function conformsApart(schema: string, credential: unknown, identity: string): Promise<Conformance> {
  const text = JSON.stringify(credential)
  if (schema.length * text.length <= IN_PLACE) return conforms(schema, credential)
  const key = `${identity}:${schema}`
  let check = running.get(key)
  if (check === undefined) {
    check = ask(schema, text).finally(() => running.delete(key))
    running.set(key, check)
  }
  return check
}
