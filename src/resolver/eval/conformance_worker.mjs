// The thread of conformance_thread.ts
import { parentPort } from 'node:worker_threads'

const { conforms } = await import('./conformance.js').catch(async (error) => {
  if (error.code !== 'ERR_MODULE_NOT_FOUND') throw error
  // the sources, in development and in tests
  const { register } = await import('tsx/esm/api')
  register()
  return import('./conformance.ts')
})

parentPort.on('message', ({ id, schema, credential }) =>
  parentPort.postMessage({ id, ...conforms(schema, JSON.parse(credential)) })
)
