import { LoggerInstance } from 'moleculer'
import { BULL_JOB_NAME } from '../../../../src/common/constant'
import knex from '../../../../src/common/utils/db_connection'
import { handleErrorGracefully } from '../../../../src/common/utils/error_handler'
import { indexerStatusManager } from '../../../../src/services/manager/indexer_status.manager'

jest.mock('ioredis', () =>
  jest.fn().mockImplementation(() => ({
    setMaxListeners: jest.fn(),
    getMaxListeners: jest.fn(() => 10),
    quit: jest.fn().mockResolvedValue('OK'),
  }))
)

jest.mock('bullmq', () => ({
  ...jest.requireActual('bullmq'),
  Queue: jest.fn().mockImplementation(() => ({
    getRepeatableJobs: jest.fn().mockResolvedValue([]),
    removeRepeatableByKey: jest.fn(),
    pause: jest.fn().mockResolvedValue(undefined),
    resume: jest.fn().mockResolvedValue(undefined),
    close: jest.fn().mockResolvedValue(undefined),
  })),
}))

describe('indexerStatusManager.getDetailedStatus', () => {
  const jobs = [BULL_JOB_NAME.CRAWL_BLOCK, BULL_JOB_NAME.HANDLE_TRANSACTION]
  let saved: Array<{ job_name: string; height: number }> = []

  const setHeight = (jobName: string, height: number) =>
    knex('block_checkpoint').insert({ job_name: jobName, height }).onConflict('job_name').merge({ height })

  beforeAll(async () => {
    saved = await knex('block_checkpoint').whereIn('job_name', jobs).select('job_name', 'height')
  })

  afterAll(async () => {
    await knex('block_checkpoint').whereIn('job_name', jobs).delete()
    if (saved.length > 0) await knex('block_checkpoint').insert(saved)
    await knex.destroy()
  })

  it('reports the last fully processed block, not the last crawled one', async () => {
    await setHeight(BULL_JOB_NAME.CRAWL_BLOCK, 5_000)
    await setHeight(BULL_JOB_NAME.HANDLE_TRANSACTION, 4_200)

    const status = await indexerStatusManager.getDetailedStatus()

    expect(status.lastProcessedBlock).toBe(4_200)
  })
})

describe('indexerStatusManager.stopIndexer recovery', () => {
  const manager = indexerStatusManager as unknown as {
    status: { isRunning: boolean; isCrawling: boolean }
    recoveryCheckTimerId: ReturnType<typeof setTimeout> | null
    stopRecoveryChecker: () => void
  }
  const rpcBadGateway = () => new Error('Bad status on response: 502')

  beforeAll(() => {
    indexerStatusManager.setLogger({
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      debug: jest.fn(),
    } as unknown as LoggerInstance)
  })

  beforeEach(() => {
    jest.useFakeTimers()
    manager.status = { isRunning: true, isCrawling: true }
  })

  afterEach(() => {
    manager.stopRecoveryChecker()
    jest.useRealTimers()
  })

  it('starts the recovery checker after a 502 from the RPC node', async () => {
    await indexerStatusManager.stopIndexer(rpcBadGateway(), 'CrawlTransactionService')

    expect(indexerStatusManager.isIndexerRunning()).toBe(false)
    expect(manager.recoveryCheckTimerId).not.toBeNull()
  })

  it('starts the recovery checker when handleErrorGracefully stops the indexer for a 502', async () => {
    const stopped = await handleErrorGracefully(
      rpcBadGateway(),
      'CrawlTransactionService',
      '[HANDLE_TRANSACTION] Error processing transactions'
    )

    expect(stopped).toBe(true)
    expect(indexerStatusManager.isIndexerRunning()).toBe(false)
    expect(manager.recoveryCheckTimerId).not.toBeNull()
  })

  it('does not start the recovery checker for an error that is not network or server related', async () => {
    await indexerStatusManager.stopIndexer(new Error('Invalid message payload'), 'CrawlTransactionService')

    expect(indexerStatusManager.isIndexerRunning()).toBe(false)
    expect(manager.recoveryCheckTimerId).toBeNull()
  })
})
