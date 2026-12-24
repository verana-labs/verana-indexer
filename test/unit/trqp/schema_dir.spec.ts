import { cpSync, existsSync, mkdtempSync, rmSync } from 'node:fs'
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
  test('is under the working directory, as in the image that has schemas and no src', () => {
    scratch = mkdtempSync(path.join(tmpdir(), 'trqp-'))
    cpSync(path.join(here, 'schemas'), path.join(scratch, 'schemas'), { recursive: true })
    process.chdir(scratch)
    expect(existsSync(path.join(scratch, 'src'))).toBe(false)
    expect(defaultSchemaDir()).toBe(path.join(process.cwd(), 'schemas', 'v5', 'trqp'))
    expect(loadTrqpSchemas().profile.profile_version).toBeTruthy()
  })
})
