import Knex from 'knex'
import { types as pgTypes } from 'pg'
import { knexConfig } from '../../knexfile'
import { Config } from '../index'

// int8 stays a string: Number() loses precision above 2^53
pgTypes.setTypeParser(20, (val: string) => val)

const environment = process.env.NODE_ENV || 'development'
const cfg = knexConfig[environment]

if (!cfg) {
  throw new Error(`Knex configuration not found for environment: ${environment}`)
}

const knex = Knex(cfg)

console.log(
  `[DB Connection] Initialized with pool size: ${cfg.pool?.max || 10} (env: ${environment}, POSTGRES_POOL_MAX: ${(Config as Record<string, unknown>).POSTGRES_POOL_MAX || 'not set'})`
)

let closing: Promise<void> | null = null

// Called by a service once it has written its last state: closing the pool on SIGTERM itself would fail that write
export function closeDb(): Promise<void> {
  closing ??= knex.destroy().catch((error) => {
    console.error('[DB] Error destroying connection pool:', error)
  })
  return closing
}

export default knex
