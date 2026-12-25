import path from 'node:path'
import { Knex } from 'knex'
import { Config } from './common'
import { installFastArrayParsers } from './core/pg_array_parsers'
import { Network } from './network'

installFastArrayParsers()

const DEFAULT_POOL_MAX = 100
const DEFAULT_STATEMENT_TIMEOUT = 600000
const DEFAULT_QUERY_TIMEOUT = 600000
const DEFAULT_CONNECTION_TIMEOUT = 60000
const DEFAULT_IDLE_IN_TX_TIMEOUT_MS = 30000

const databaseName = Network.databaseName

const isProduction = process.env.NODE_ENV === 'production'
const migrationExtension = isProduction ? '.js' : '.ts'
function getMigrationsDirectory(): string {
  const baseDir = process.cwd()
  if (isProduction) {
    return path.join(baseDir, 'dist', 'src', 'migrations')
  }
  return path.join(baseDir, 'src', 'migrations')
}

const migrationsDirectory = getMigrationsDirectory()
export const migrationLayout = { directory: migrationsDirectory, extension: migrationExtension as '.ts' | '.js' }

const toInt = (value: string | number | undefined, fallback: number): number => parseInt(String(value ?? fallback), 10)

const connectionTimeoutSource = (Config as Record<string, unknown>).POSTGRES_CONNECTION_TIMEOUT
const statementTimeoutSource = (Config as Record<string, unknown>).POSTGRES_STATEMENT_TIMEOUT
const queryTimeoutSource = (Config as Record<string, unknown>).POSTGRES_QUERY_TIMEOUT

const getBaseConnection = () => ({
  host: Config.POSTGRES_HOST || 'localhost',
  user: Config.POSTGRES_USER,
  password: String(Config.POSTGRES_PASSWORD ?? ''),
  port: Config.POSTGRES_PORT,
  connectionTimeoutMillis: isLightweightMode()
    ? 120000
    : toInt(connectionTimeoutSource as string | number | undefined, DEFAULT_CONNECTION_TIMEOUT),
  statement_timeout: toInt(statementTimeoutSource as string | number | undefined, DEFAULT_STATEMENT_TIMEOUT),
  query_timeout: toInt(queryTimeoutSource as string | number | undefined, DEFAULT_QUERY_TIMEOUT),
})

export const buildTestConnection = (env: NodeJS.ProcessEnv = process.env) => {
  const base = getBaseConnection()
  return {
    ...base,
    host: env.TEST_DB_HOST || 'localhost',
    port: env.TEST_DB_PORT ? toInt(env.TEST_DB_PORT, 5432) : base.port,
    user: env.TEST_DB_USER || base.user,
    password: env.TEST_DB_PASSWORD !== undefined ? env.TEST_DB_PASSWORD : base.password,
    database: env.TEST_DB_NAME || Config.POSTGRES_DB_TEST,
  }
}

const baseMigrations = {
  directory: migrationsDirectory,
  loadExtensions: [migrationExtension],
}

const createPool = (min: number, max: number, acquireTimeout: number = 60000) => {
  const poolAcquireTimeout = toInt(
    (Config as Record<string, unknown>).POSTGRES_POOL_ACQUIRE_TIMEOUT as string | number | undefined,
    acquireTimeout
  )
  const poolCreateTimeout = toInt(
    (Config as Record<string, unknown>).POSTGRES_POOL_CREATE_TIMEOUT as string | number | undefined,
    30000
  )
  const poolDestroyTimeout = toInt(
    (Config as Record<string, unknown>).POSTGRES_POOL_DESTROY_TIMEOUT as string | number | undefined,
    5000
  )

  const idleInTxTimeout = toInt(
    (Config as Record<string, unknown>).POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS as string | number | undefined,
    DEFAULT_IDLE_IN_TX_TIMEOUT_MS
  )

  return {
    min,
    max,
    acquireTimeoutMillis: poolAcquireTimeout,
    idleTimeoutMillis: 5000,
    reapIntervalMillis: 500,
    createTimeoutMillis: poolCreateTimeout,
    destroyTimeoutMillis: poolDestroyTimeout,
    propagateCreateError: false,
    createRetryIntervalMillis: 200,
    afterCreate: (conn: any, done: (err: Error | null, conn: any) => void) => {
      conn.query(`SET idle_in_transaction_session_timeout = ${idleInTxTimeout};`, (err: Error | null) =>
        done(err, conn)
      )
    },
  }
}

const isLightweightMode = () => process.env.MIGRATION_MODE === 'lightweight'
const lightweightAcquireTimeout = 120000

export const knexConfig: Record<string, Knex.Config> = {
  development: {
    client: 'pg',
    migrations: {
      ...baseMigrations,
      tableName: 'knex_migrations',
      disableTransactions: false,
    },
    connection: { ...getBaseConnection(), database: databaseName },
    pool: isLightweightMode()
      ? createPool(1, 2, lightweightAcquireTimeout)
      : createPool(2, toInt(Config.POSTGRES_POOL_MAX, DEFAULT_POOL_MAX), 60000),
    acquireConnectionTimeout: isLightweightMode() ? lightweightAcquireTimeout : 60000,
    asyncStackTraces: false,
  },
  test: {
    client: 'pg',
    migrations: {
      ...baseMigrations,
      tableName: 'knex_migrations',
      disableTransactions: false,
    },
    connection: buildTestConnection(),
    pool: isLightweightMode() ? createPool(1, 2, lightweightAcquireTimeout) : createPool(1, 5, 60000),
    acquireConnectionTimeout: isLightweightMode() ? lightweightAcquireTimeout : 60000,
    asyncStackTraces: false,
  },
  production: {
    client: 'pg',
    migrations: {
      ...baseMigrations,
      tableName: 'knex_migrations',
      disableTransactions: false,
    },
    connection: { ...getBaseConnection(), database: databaseName },
    pool: isLightweightMode()
      ? createPool(1, 2, lightweightAcquireTimeout)
      : createPool(2, toInt(Config.POSTGRES_POOL_MAX, DEFAULT_POOL_MAX), 60000),
    acquireConnectionTimeout: isLightweightMode() ? lightweightAcquireTimeout : 60000,
    asyncStackTraces: false,
  },
}

export const getConfigForEnv = (env?: string): Knex.Config => {
  const resolvedEnv = env || process.env.NODE_ENV || 'development'
  const envConfig = knexConfig[resolvedEnv]

  if (!envConfig) {
    throw new Error(`Invalid NODE_ENV: ${resolvedEnv}. Must be one of: development, test, production`)
  }

  return envConfig
}

export default getConfigForEnv
