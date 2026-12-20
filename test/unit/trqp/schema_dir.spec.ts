import { cpSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { afterEach, describe, expect, test } from '@jest/globals'
import { defaultSchemaDir, loadTrqpSchemas } from '../../../src/trqp/schemas'

const here = process.cwd()
let scratch: string | undefined

afterEach(() => {
  process.chdir(here)
  if (scratch) rmSync(scratch, { recursive: true, force: true })
  scratch = undefined
})

describe('the TRQP schema directory', () => {
  test('is next to the module when the module knows its directory', () => {
    expect(defaultSchemaDir(path.join(here, 'src', 'trqp'))).toBe(path.join(here, 'src', 'trqp', 'schemas'))
  })

  test('is under the working directory when the module has no directory (ES module output)', () => {
    scratch = mkdtempSync(path.join(tmpdir(), 'trqp-'))
    cpSync(path.join(here, 'src', 'trqp', 'schemas'), path.join(scratch, 'src', 'trqp', 'schemas'), { recursive: true })
    process.chdir(scratch)
    const dir = defaultSchemaDir(null)
    expect(dir).toBe(path.join(process.cwd(), 'src', 'trqp', 'schemas'))
    expect(loadTrqpSchemas(dir).profile.profile_version).toBeTruthy()
  })
})
