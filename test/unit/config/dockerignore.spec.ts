import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'

const lines = readFileSync(path.join(process.cwd(), '.dockerignore'), 'utf8')
  .split('\n')
  .map((l) => l.trim())
  .filter(Boolean)

describe('the image build context', () => {
  test.each(['node_modules', 'dist', '.git'])('leaves out %s of the host', (entry) => {
    expect(lines).toContain(entry)
  })
})
