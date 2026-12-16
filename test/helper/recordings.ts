import path from 'node:path'

// The M0 chain recordings; IDX5_RECORDINGS_DIR points at another folder with the same files
export const RECORDINGS_DIR =
  process.env.IDX5_RECORDINGS_DIR ?? path.resolve(__dirname, '..', 'fixtures', 'recordings', 'm0')
export const recordingFile = (name: string): string => path.join(RECORDINGS_DIR, name)
