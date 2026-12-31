import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { loadEnvFiles } from '../../../src/common/utils/loadEnv'
import { applierSettings } from '../../../src/core/apply/settings'

const EXAMPLE = 'CHAIN_RPC=https://example.test/\nPOSTGRES_DB=example\n'

function load(files: Record<string, string>, env: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'load-env-'))
  try {
    for (const [name, text] of Object.entries(files)) fs.writeFileSync(path.join(dir, name), text)
    loadEnvFiles(env, [dir])
    return env
  } finally {
    fs.rmSync(dir, { recursive: true, force: true })
  }
}

describe('loadEnvFiles', () => {
  test('the example CHAIN_RPC fills an empty environment', () => {
    expect(load({ '.env.example': EXAMPLE }).CHAIN_RPC).toBe('https://example.test/')
  })

  test('RPC_ENDPOINT set in the environment wins over the example CHAIN_RPC', () => {
    const env = load({ '.env.example': EXAMPLE }, { RPC_ENDPOINT: 'http://node:26657' })
    expect(env.CHAIN_RPC).toBeUndefined()
    expect(applierSettings(env).chainRpc).toBe('http://node:26657')
  })

  test('RPC_ENDPOINT set in .env wins over the example CHAIN_RPC', () => {
    const env = load({ '.env': 'RPC_ENDPOINT=http://node:26657\n', '.env.example': EXAMPLE })
    expect(applierSettings(env).chainRpc).toBe('http://node:26657')
  })

  test('the order of the files does not matter: a docker.env default does not win either', () => {
    const env = load({ 'docker.env': EXAMPLE, '.env': 'RPC_ENDPOINT=http://node:26657\n' })
    expect(applierSettings(env).chainRpc).toBe('http://node:26657')
  })

  test('an explicit CHAIN_RPC still wins over an explicit RPC_ENDPOINT', () => {
    const env = load({ '.env': 'RPC_ENDPOINT=http://b\nCHAIN_RPC=http://a\n', '.env.example': EXAMPLE })
    expect(applierSettings(env).chainRpc).toBe('http://a')
  })

  test('an environment value is never replaced by a file', () => {
    const env = load({ '.env': 'CHAIN_RPC=http://file\n', '.env.example': EXAMPLE }, { CHAIN_RPC: 'http://env' })
    expect(env.CHAIN_RPC).toBe('http://env')
    expect(env.POSTGRES_DB).toBe('example')
  })
})
