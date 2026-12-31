import path from 'node:path'
import { afterAll, afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { listMigrationFiles } from '../../src/common/utils/migrations'
import { getConfigForEnv, migrationLayout } from '../../src/knexfile'

const fixtures = path.join(__dirname, '..', 'fixtures')
const tableName = 'idx5_probe_migrations'

const db: Knex = knexFactory({ ...getConfigForEnv('test'), pool: { min: 0, max: 2 } })

// knex's own loader uses a dynamic import that jest cannot run; this source lists the same files, in the same order
const options = (directory: string) => ({
  tableName,
  migrationSource: {
    getMigrations: async () => listMigrationFiles(directory, '.ts'),
    getMigrationName: (file: string) => file,
    getMigration: (file: string) => import(path.join(directory, file)),
  },
})

describe('migration runner', () => {
  const cleanup = async () => {
    await db.schema.dropTableIfExists('idx5_migration_probe')
    await db.schema.dropTableIfExists(tableName)
    await db.schema.dropTableIfExists(`${tableName}_lock`)
  }

  beforeEach(cleanup)
  afterEach(cleanup)
  afterAll(async () => {
    await db.destroy()
  })

  test('the layout points at src/migrations in dev and test', () => {
    expect(migrationLayout.directory).toBe(path.join(process.cwd(), 'src', 'migrations'))
    expect(migrationLayout.extension).toBe('.ts')
  })

  test('an empty migration set runs and rolls back', async () => {
    const [batch, applied] = await db.migrate.latest(options(path.join(fixtures, 'migrations_empty')))

    expect(applied).toEqual([])
    expect(batch).toBe(1)
    const [rolled, undone] = await db.migrate.rollback(options(path.join(fixtures, 'migrations_empty')), true)
    expect(undone).toEqual([])
    expect(rolled).toBe(0)
  })

  test('a sample migration applies and rolls back', async () => {
    const dir = path.join(fixtures, 'migrations')

    const [, applied] = await db.migrate.latest(options(dir))
    expect(applied).toEqual(['m0t_sample_001_probe.ts'])
    expect(await db.schema.hasTable('idx5_migration_probe')).toBe(true)

    const [, undone] = await db.migrate.rollback(options(dir), true)
    expect(undone).toEqual(['m0t_sample_001_probe.ts'])
    expect(await db.schema.hasTable('idx5_migration_probe')).toBe(false)
  })

  test('a second run applies nothing', async () => {
    const dir = path.join(fixtures, 'migrations')
    await db.migrate.latest(options(dir))

    const [, applied] = await db.migrate.latest(options(dir))

    expect(applied).toEqual([])
  })
})
