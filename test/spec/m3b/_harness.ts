// The M3b suite runs on the M1b seam: the same four entry points, one database per scenario.
export { type Api, notifyProcessed, setIndexerState, startApi, syncRecording } from '../m1b/_harness'

export const dbName = (tag: string): string => `${process.env.TEST_DB_NAME ?? 'idx5_m3bu5'}_m3b_${tag}`
