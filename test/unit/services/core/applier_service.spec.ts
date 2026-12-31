import { describe, expect, jest, test } from '@jest/globals'
import { ServiceBroker } from 'moleculer'
import type { RunResult } from '../../../../src/core/apply/applier'

const stopped: RunResult = { status: 'stopped', error: null, processedHeight: 7, blocks: 7, commits: 1, elapsedMs: 5 }

async function service() {
  const { default: ApplierService } = await import('../../../../src/services/core/applier.service')
  const broker = new ServiceBroker({ logger: false })
  const created = broker.createService(ApplierService as never) as unknown as {
    follow(run: Promise<RunResult>): Promise<void>
    exit: (code: number) => void
  }
  const exit = jest.fn<(code: number) => void>()
  created.exit = exit
  return { created, exit, broker }
}

describe('applier service', () => {
  test('a run that rejects ends the process with a non-zero code', async () => {
    const { created, exit } = await service()
    await created.follow(Promise.reject(new Error('Connection terminated unexpectedly')))
    expect(exit).toHaveBeenCalledWith(1)
  })

  test('a layout that finds no module fails the start', async () => {
    const { broker } = await service()
    const rpc = process.env.CHAIN_RPC
    process.env.CHAIN_RPC = 'http://127.0.0.1:1'
    const cwd = jest.spyOn(process, 'cwd').mockReturnValue('/nonexistent')
    try {
      await expect(broker.start()).rejects.toThrow(/no modules in \/nonexistent\/src\/modules: .*NODE_ENV/)
    } finally {
      cwd.mockRestore()
      if (rpc === undefined) delete process.env.CHAIN_RPC
      else process.env.CHAIN_RPC = rpc
    }
    await broker.stop()
  })

  test('a recorded stop keeps the process up', async () => {
    const { created, exit } = await service()
    await created.follow(Promise.resolve(stopped))
    expect(exit).not.toHaveBeenCalled()
  })

  test('a run that ends in done or aborted keeps the process up', async () => {
    const { created, exit } = await service()
    await created.follow(Promise.resolve({ ...stopped, status: 'done' }))
    await created.follow(Promise.resolve({ ...stopped, status: 'aborted' }))
    expect(exit).not.toHaveBeenCalled()
  })
})
