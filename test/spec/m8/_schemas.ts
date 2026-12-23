// The pinned 3ce1f15 schemas, read through the resolver loader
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

// sha256 of the vendored files: byte for byte those of the 3ce1f15 pin (schemas/SOURCE)
export const PINNED: Record<string, string> = {
  'vt/changes.schema.json': '387fe45c46739dbe03ca407c708258d11bd3bae05d5c3441fe521b51ba4213b2',
  'vt/list-changes.schema.json': '9afb72b9bb9e27b87fc1faae6bea57c001d6b41a5b56e79d2a03df7637700e8a',
  'vt/list-indexed-dids.schema.json': '878445b8660a67c092df1db9bf01dfdd85826d5a95473840d4bb00745c2130d1',
  'vt/request.schema.json': '1e13a95e1da34fa4ae722a29bac50a56f27a0869c6f0c2ebb9b42ef5a30ce7c1',
  'vt/response.schema.json': '591de64c079a0b4eb0106c182f795e6c28b2908d05c06ac9acdd5de513949ff5',
  'vt/subscribe.schema.json': 'b2c1e5b9f326ce802540ae2d4342e58882b36a902deb25aac98b2d484e75c61e',
  'trqp/profile.json': '3d149222a9d32968033876693b6ad4ba97922316ec6aa5fa6d0149fe09888824',
}

// name is one of changes, list-changes, list-indexed-dids, request, response, subscribe
export const validator = (name: string, def?: string): ValidateFunction =>
  vtSchemas().validator(`${name}.schema.json` as VtSchemaFile, def)
