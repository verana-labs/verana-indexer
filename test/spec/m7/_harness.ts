// The statistics suite runs on the shared seam: the same four entry points, one database per scenario.
export { type Api, notifyProcessed, setIndexerState, startApi, syncRecording } from '../m1b/_harness'

export const dbName = (tag: string): string => `${process.env.TEST_DB_NAME ?? 'idx5_m7u5'}_m7_${tag}`
