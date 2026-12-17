import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, test } from '@jest/globals'
import { assertMigrationNames, listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'

const dirs: string[] = []
const tmp = (files: string[]) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'idx5-mig-'))
  dirs.push(dir)
  for (const file of files) writeFileSync(path.join(dir, file), '')
  return dir
}

afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true })
})

describe('migration names', () => {
  test.each([
    'm1a_core_001_segments',
    'm5a1_ac_012_accreditations',
    'm0t_sample_001_probe_table',
  ])('%s is valid', (name) => expect(MIGRATION_NAME.test(name)).toBe(true))

  test.each([
    '001_segments',
    'm1a_core_segments',
    'm1a_core_1_segments',
    'M1a_core_001_x',
    'm1a_core_001_',
  ])('%s is rejected', (name) => expect(MIGRATION_NAME.test(name)).toBe(false))

  test('files are listed in lexical order, only with the extension and not declarations', () => {
    const dir = tmp([
      'm1b_api_001_x.ts',
      'm1a_core_002_b.ts',
      'm1a_core_001_a.ts',
      'm1a_core_003_c.d.ts',
      'notes.md',
      'm1a_core_004_d.js',
    ])

    expect(listMigrationFiles(dir, '.ts')).toEqual(['m1a_core_001_a.ts', 'm1a_core_002_b.ts', 'm1b_api_001_x.ts'])
    expect(listMigrationFiles(dir, '.js')).toEqual(['m1a_core_004_d.js'])
  })

  test('a missing directory lists nothing', () => {
    expect(listMigrationFiles('/nonexistent/idx5', '.ts')).toEqual([])
  })

  test('assertMigrationNames names every bad file', () => {
    expect(() => assertMigrationNames(['m1a_core_001_a.ts'], '.ts')).not.toThrow()
    expect(() => assertMigrationNames(['m1a_core_001_a.ts', 'bad.ts', '002_x.ts'], '.ts')).toThrow(/bad\.ts, 002_x\.ts/)
  })
})
