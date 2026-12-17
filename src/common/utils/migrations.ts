import { existsSync, readdirSync } from 'node:fs'

// <milestone prefix>_<seq>_<name>, e.g. m1a_core_001_segments.ts
export const MIGRATION_NAME = /^[a-z][a-z0-9]*(?:_[a-z][a-z0-9]*)*_\d{3}_[a-z0-9]+(?:_[a-z0-9]+)*$/

export type MigrationExtension = '.ts' | '.js'

// Lexical order, which is the order knex applies them in
export function listMigrationFiles(directory: string, extension: MigrationExtension): string[] {
  if (!existsSync(directory)) return []
  return readdirSync(directory)
    .filter((file) => file.endsWith(extension) && !file.endsWith(`.d${extension}`))
    .sort()
}

export function assertMigrationNames(files: string[], extension: MigrationExtension): void {
  const bad = files.filter((file) => !MIGRATION_NAME.test(file.slice(0, -extension.length)))
  if (bad.length > 0) {
    throw new Error(`migration names must look like <prefix>_<seq>_<name>${extension}: ${bad.join(', ')}`)
  }
}
