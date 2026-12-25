// Seam of the M2 suite: the M1b seam (the real applier and API over a recording) and the names of the M2 databases.
import { dbName as m1bDbName } from '../m1b/_harness'

export {
  type Api,
  type Harness,
  notifyProcessed,
  setIndexerState,
  startApi,
  syncRecording,
} from '../m1b/_harness'

// One database per scenario; the prefix keeps the global teardown dropping them
export const dbName = (tag: string): string => m1bDbName(`m2_${tag}`)
