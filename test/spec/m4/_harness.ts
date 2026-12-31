// The suite runs on the seam of the generic methods: the same four entry points, one database per scenario. The fake
// node holds the last chain of the recording alone, as a node does: heights of an earlier chain answer null, and the
// live run checks the proxied values against a real node.
export { type Api, notifyProcessed, setIndexerState, startApi, syncRecording } from '../m1b/_harness'

export const dbName = (tag: string): string => `${process.env.TEST_DB_NAME ?? 'idx5_m4u5'}_m4_${tag}`
