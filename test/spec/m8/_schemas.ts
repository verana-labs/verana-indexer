// The pinned c3584b5 schemas, read through the resolver loader
import { Buffer } from 'node:buffer'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { ValidateFunction } from 'ajv/dist/2020'
import { defaultSchemaDir, type VtSchemaFile, vtSchemas } from '../../../src/resolver/schemas'
import { defaultSchemaDir as trqpSchemaDir } from '../../../src/trqp/schemas'

// vt files come from the vendored folder, the profile from the TRQP one
export const readSchemaFile = (rel: string): Buffer =>
  rel.startsWith('trqp/')
    ? readFileSync(path.join(trqpSchemaDir(), path.basename(rel)))
    : readFileSync(path.join(defaultSchemaDir(), path.basename(rel)))

// sha256 of the vendored files: byte for byte those of the c3584b5 pin (schemas/SOURCE), but response.schema.json,
// whose ecsWhitelist holds Ecosystem ids (verifiable-trust-spec#94)
export const PINNED: Record<string, string> = {
  'vt/changes.schema.json': '979cad905396ff2e332d8f7ccadb9658e6fb766646ce615de30925619bd93e19',
  'vt/list-changes.schema.json': '9afb72b9bb9e27b87fc1faae6bea57c001d6b41a5b56e79d2a03df7637700e8a',
  'vt/list-indexed-dids.schema.json': 'b26320924428335fc2cfa2bfb34b2b353615b7556bb95e650c809cc6e095c7ac',
  'vt/request.schema.json': 'f49c2930298600e578346e250a53dc8a4635d85bf3d06f5ffa661ff8ab3d36c7',
  'vt/response.schema.json': '595c3c848cf96a617a3c842adc68998b8474021458581f88dfede30041e33087',
  'vt/subscribe.schema.json': '3c382c3bb3763212608f2357af20d48743f2cff501de4a70adb76e05dd0a2ee8',
  'trqp/profile.json': '3d149222a9d32968033876693b6ad4ba97922316ec6aa5fa6d0149fe09888824',
}

// name is one of changes, list-changes, list-indexed-dids, request, response, subscribe
export const validator = (name: string, def?: string): ValidateFunction =>
  vtSchemas().validator(`${name}.schema.json` as VtSchemaFile, def)
