// The suite runs on the seam of the generic methods: the same four entry points, one database per scenario.
import { dbName as m1bDbName } from '../m1b/_harness'

export { type Api, notifyProcessed, setIndexerState, startApi, syncRecording } from '../m1b/_harness'

export const dbName = (tag: string): string => m1bDbName(`m5a1_${tag}`)
