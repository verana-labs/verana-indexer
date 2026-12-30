import path from 'node:path'

const fixtures = path.resolve(__dirname, '..', 'fixtures', 'recordings')
const override = process.env.IDX5_RECORDINGS_DIR

// The committed chain recordings; IDX5_RECORDINGS_DIR points at another folder with the same files
export const M0_DIR = path.join(fixtures, 'm0')
export const M2_DIR = path.join(fixtures, 'm2')
export const M3A_DIR = path.join(fixtures, 'm3a')
export const M3B_DIR = path.join(fixtures, 'm3b')
export const M4_DIR = path.join(fixtures, 'm4')
export const M5A1_DIR = path.join(fixtures, 'm5a1')
export const M5A1_SYNTHETIC_DIR = path.join(M5A1_DIR, 'synthetic')
export const M5A2_DIR = path.join(fixtures, 'm5a2')
export const M5A2_SYNTHETIC_DIR = path.join(M5A2_DIR, 'synthetic')
export const M6_DIR = path.join(fixtures, 'm6')
export const M6_SYNTHETIC_DIR = path.join(M6_DIR, 'synthetic')
export const M5B_DIR = path.join(fixtures, 'm5b')
export const M5B_SYNTHETIC_DIR = path.join(M5B_DIR, 'synthetic')
export const M7_DIR = path.join(fixtures, 'm7')
export const M7_SYNTHETIC_DIR = path.join(M7_DIR, 'synthetic')
export const M9_DIR = path.join(fixtures, 'm9')
// Creation fees, reserved identifiers and sponsored fees, with the node's REST answers
export const CREATION_FEES_DIR = path.join(fixtures, 'creation_fees')
export const RECORDINGS_DIR = override ?? M0_DIR
export const M2_RECORDINGS_DIR = override ?? M2_DIR
export const recordingFile = (name: string): string => path.join(RECORDINGS_DIR, name)

// Every recording folder the generic replay suites run over
export const RECORDING_SETS: [string, string][] = override
  ? [['recordings', override]]
  : [
      ['m0', M0_DIR],
      ['m2', M2_DIR],
      ['m3a', M3A_DIR],
      ['m3b', M3B_DIR],
      ['m4', M4_DIR],
      ['m5a1', M5A1_DIR],
      ['m5a2', M5A2_DIR],
      ['m6', M6_DIR],
      ['m5b', M5B_DIR],
      ['m7', M7_DIR],
      ['creation_fees', CREATION_FEES_DIR],
    ]
