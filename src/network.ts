import * as dotenv from 'dotenv'
import { loadEnvFiles } from './common/utils/loadEnv'

loadEnvFiles()
dotenv.config()

export const Network = {
  databaseName: process.env.POSTGRES_DB || 'verana_testnet1',
}
