import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'

const compose = readFileSync(path.join(process.cwd(), 'docker/docker-compose-full.yml'), 'utf8')
const line = compose.split('\n').find((l) => l.trim().startsWith('CHAIN_RPC:')) ?? ''

describe('docker-compose-full chain RPC', () => {
  test('an explicit CHAIN_RPC wins, then RPC_ENDPOINT, then the testnet default', () => {
    const m = line.match(/\$\{CHAIN_RPC:-\$\{RPC_ENDPOINT:-([^}]+)\}\}/)
    expect(m?.[1]).toBe('https://rpc.testnet.verana.network/')
  })
})

describe('docker.env', () => {
  test('does not set CHAIN_RPC, which would shadow an explicit RPC_ENDPOINT in the compose file', () => {
    const env = readFileSync(path.join(process.cwd(), 'docker/docker.env'), 'utf8')
    expect(env.split('\n').some((l) => l.startsWith('CHAIN_RPC='))).toBe(false)
  })
})
