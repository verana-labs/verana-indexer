import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

test('the migration stops when its directory does not exist', () => {
  const script = path.resolve('src/scripts/migrate-if-needed.ts')
  const tsx = pathToFileURL(require.resolve('tsx')).href
  const cwd = mkdtempSync(path.join(tmpdir(), 'migrate-'))
  try {
    const run = spawnSync(process.execPath, ['--import', tsx, script], {
      cwd,
      encoding: 'utf8',
      env: { ...process.env, NODE_ENV: 'production', NODE_OPTIONS: '' },
    })
    expect(run.stderr).toMatch(/no migrations in .*dist.*: .*NODE_ENV/)
    expect(run.status).toBe(1)
  } finally {
    rmSync(cwd, { recursive: true, force: true })
  }
}, 60_000)
