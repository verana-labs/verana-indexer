import { toBase64, toUtf8 } from '@cosmjs/encoding'
import fs from 'fs'
import { ServiceBroker } from 'moleculer'

jest.mock('../../../src/common', () => ({
  ...jest.requireActual('../../../src/common'),
  getHttpBatchClient: jest.fn(),
}))

import { getHttpBatchClient } from '../../../src/common'
import knex from '../../../src/common/utils/db_connection'
import { getModuleParams } from '../../../src/common/utils/params_service'
import { Network } from '../../../src/network'
import GenesisParamsService from '../../../src/services/params/params.service'

describe('GenesisParamsService', () => {
  const broker = new ServiceBroker({ logger: false })
  const service: any = broker.createService(GenesisParamsService)
  const modules = ['cs', 'xr', 'td', 'gf']
  let saved: { params: Array<Record<string, unknown>>; history: Array<Record<string, unknown>> } = {
    params: [],
    history: [],
  }

  beforeAll(async () => {
    saved = {
      params: await knex('module_params').whereIn('module', modules),
      history: await knex('module_params_history').whereIn('module', modules),
    }
    await knex('module_params_history').whereIn('module', modules).delete()
    await knex('module_params').whereIn('module', modules).delete()
    await knex('module_params').insert([
      {
        module: 'cs',
        params: JSON.stringify({ params: { credential_schema_schema_max_size: '8192' }, schemas: [] }),
        updated_at: new Date(),
      },
      {
        module: 'xr',
        params: JSON.stringify({ params: { max_validity_duration: '31536000s' } }),
        updated_at: new Date(),
      },
    ])
  })

  afterAll(async () => {
    await knex('module_params_history').whereIn('module', modules).delete()
    await knex('module_params').whereIn('module', modules).delete()
    if (saved.params.length > 0) await knex('module_params').insert(saved.params)
    if (saved.history.length > 0) await knex('module_params_history').insert(saved.history)
    await broker.stop()
    await knex.destroy()
  })

  it('records the change against params seeded from genesis, so At-Block-Height sees it', async () => {
    const result = await service.handleUpdateParams({
      params: {
        message: { type: '/verana.cs.v1.MsgUpdateParams', params: { credential_schema_schema_max_size: '9000' } },
        height: 81712,
      },
    })

    expect(result.success).toBe(true)
    const history = await knex('module_params_history').where({ module: 'cs', height: 81712 }).first()
    expect(history?.event_type).toBe('UPDATE_PARAMS')
    expect(history?.changes).toEqual({ credential_schema_schema_max_size: { old: '8192', new: '9000' } })
    expect((await getModuleParams('cs', 81712))?.params.credential_schema_schema_max_size).toBe(9000)
  })

  it('applies an exchange-rate module params update', async () => {
    const result = await service.handleUpdateParams({
      params: {
        message: { type: '/verana.xr.v1.MsgUpdateParams', params: { max_validity_duration: '7200s' } },
        height: 81800,
      },
    })

    expect(result.success).toBe(true)
    const row = await knex('module_params').where({ module: 'xr' }).first()
    expect(typeof row.params === 'string' ? JSON.parse(row.params) : row.params).toEqual({
      max_validity_duration: '7200s',
    })
  })

  describe('seed from the chain genesis', () => {
    const seedModules = ['td', 'gf']
    const chainGenesis = {
      initial_height: '1',
      app_state: {
        td: {
          params: {
            trust_deposit_rate: '0.05',
            user_agent_reward_rate: '0.1',
            trust_deposit_max_yield_rate: '0.15',
            trust_deposit_block_reward_share: '0.2',
          },
        },
        gf: { params: { max_documents: '5' } },
        bank: { balances: [] },
      },
    }
    const staleDiskGenesis = {
      initial_height: '1',
      app_state: {
        td: { params: { trust_deposit_rate: '0.2', user_agent_reward_rate: '0.2' } },
        gf: { params: { max_documents: '99' } },
      },
    }
    const execute = jest.fn()
    const storedParams = async (module: string) => {
      const row = await knex('module_params').where({ module }).first()
      if (!row) return undefined
      return typeof row.params === 'string' ? JSON.parse(row.params) : row.params
    }

    beforeAll(() => {
      Network.RPC = Network.RPC || 'http://chain.test'
      ;(getHttpBatchClient as jest.Mock).mockReturnValue({ execute })
    })

    beforeEach(async () => {
      execute.mockReset()
      await knex('module_params_history').whereIn('module', seedModules).delete()
      await knex('module_params').whereIn('module', seedModules).delete()
    })

    afterEach(async () => {
      jest.restoreAllMocks()
      await service.stopped()
    })

    it('seeds from the genesis of the chain, not from the genesis.json on disk', async () => {
      const realReadFileSync = fs.readFileSync
      jest.spyOn(fs, 'existsSync').mockReturnValue(true)
      jest
        .spyOn(fs, 'readFileSync')
        .mockImplementation(((file: fs.PathOrFileDescriptor, options?: unknown) =>
          String(file).endsWith('genesis.json')
            ? JSON.stringify(staleDiskGenesis)
            : realReadFileSync(file, options as BufferEncoding)) as typeof fs.readFileSync)
      execute.mockResolvedValue({ result: { genesis: chainGenesis } })

      const result = await service.syncParams({})

      expect(result.success).toBe(true)
      const td = await storedParams('td')
      expect(td).toEqual(chainGenesis.app_state.td)
      expect(td.params.trust_deposit_max_yield_rate).toBe('0.15')
      expect(td.params.trust_deposit_block_reward_share).toBe('0.2')
      expect(await storedParams('gf')).toEqual(chainGenesis.app_state.gf)
    })

    it('does not overwrite the params a module already has', async () => {
      const current = { params: { trust_deposit_rate: '0.07', user_agent_reward_rate: '0.1' } }
      await knex('module_params').insert({ module: 'td', params: JSON.stringify(current), updated_at: new Date() })
      execute.mockResolvedValue({ result: { genesis: chainGenesis } })

      await service.syncParams({})

      expect(await storedParams('td')).toEqual(current)
      expect(await storedParams('gf')).toEqual(chainGenesis.app_state.gf)
    })

    const captureScheduledRetries = () => {
      const realSetTimeout = global.setTimeout
      const retries: Array<() => Promise<void>> = []
      jest.spyOn(global, 'setTimeout').mockImplementation(((callback: () => Promise<void>, delay?: number) => {
        if (delay === 30_000) {
          retries.push(callback)
          return realSetTimeout(() => undefined, 0)
        }
        return realSetTimeout(callback, delay)
      }) as typeof setTimeout)
      return retries
    }

    it('seeds nothing while the chain is unreachable and seeds on the next attempt', async () => {
      const retries = captureScheduledRetries()
      execute.mockRejectedValueOnce(new Error('connect ECONNREFUSED'))

      await service.started()

      expect(await storedParams('td')).toBeUndefined()
      expect(retries).toHaveLength(1)

      execute.mockResolvedValue({ result: { genesis: chainGenesis } })
      await retries[0]()

      expect(await storedParams('td')).toEqual(chainGenesis.app_state.td)
    })

    it('schedules another retry when the database has no connection on a retry', async () => {
      const retries = captureScheduledRetries()
      execute.mockRejectedValueOnce(new Error('connect ECONNREFUSED'))
      await service.started()
      execute.mockResolvedValue({ result: { genesis: chainGenesis } })
      jest
        .spyOn((knex as any).context, 'transaction')
        .mockRejectedValueOnce(new Error('Timeout acquiring a connection'))

      await retries[0]()

      expect(await storedParams('td')).toBeUndefined()
      expect(retries).toHaveLength(2)

      await retries[1]()

      expect(await storedParams('td')).toEqual(chainGenesis.app_state.td)
    })

    describe('when the genesis is too large for a single response', () => {
      const internalError = () => new Error(JSON.stringify({ code: -32603, message: 'Internal error' }))
      const serialized = JSON.stringify(chainGenesis)
      const middle = Math.floor(serialized.length / 2)
      const chunk = (part: string) => ({ result: { data: toBase64(toUtf8(part)) } })

      it('seeds the genesis combined from genesis_chunked', async () => {
        execute
          .mockRejectedValueOnce(internalError())
          .mockResolvedValueOnce(chunk(serialized.slice(0, middle)))
          .mockResolvedValueOnce(chunk(serialized.slice(middle)))
          .mockRejectedValueOnce(internalError())

        const result = await service.syncParams({})

        expect(result.success).toBe(true)
        expect(execute.mock.calls.map(([request]) => [request.method, request.params?.chunk])).toEqual([
          ['genesis', undefined],
          ['genesis_chunked', '0'],
          ['genesis_chunked', '1'],
          ['genesis_chunked', '2'],
        ])
        expect(await storedParams('td')).toEqual(chainGenesis.app_state.td)
        expect(await storedParams('gf')).toEqual(chainGenesis.app_state.gf)
      })

      it('seeds nothing when a chunk fails with an unparseable error', async () => {
        execute
          .mockRejectedValueOnce(internalError())
          .mockResolvedValueOnce(chunk(serialized))
          .mockRejectedValueOnce(new Error('socket hang up'))

        const result = await service.syncParams({})

        expect(result.success).toBe(false)
        expect(await storedParams('td')).toBeUndefined()
        expect(await storedParams('gf')).toBeUndefined()
      })
    })
  })
})
