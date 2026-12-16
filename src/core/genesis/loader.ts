import { createHash } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { parseTimeNs } from '../decode/time'
import type { BlockSource, GenesisDoc } from '../fetch/source'
import type { GenesisInfo } from '../types'
import { genesisKind } from './kind'

export interface ParsedGenesis extends Omit<GenesisInfo, 'vprId'> {
  appState: unknown
  // sha-256 of the document as parsed
  hash: string
}

// The configured file when given, else the node's genesis
export async function loadGenesis(source: BlockSource, file?: string): Promise<GenesisDoc> {
  if (!file) return source.genesis()
  const doc = JSON.parse(await readFile(file, 'utf8')) as GenesisDoc & { genesis?: GenesisDoc }
  return doc.genesis && typeof doc.genesis === 'object' && doc.chain_id === undefined ? doc.genesis : doc
}

export function parseGenesis(doc: GenesisDoc): ParsedGenesis {
  if (!doc.chain_id || !doc.genesis_time) throw new Error('genesis has no chain_id or genesis_time')
  const height = Number(doc.initial_height === undefined || doc.initial_height === '' ? '1' : doc.initial_height)
  if (!Number.isSafeInteger(height) || height < 0)
    throw new Error(`genesis initial_height is invalid: ${doc.initial_height}`)
  return {
    chainId: doc.chain_id,
    initialHeight: height === 0 ? 1 : height,
    genesisTimeNs: parseTimeNs(doc.genesis_time),
    kind: genesisKind(doc.app_state),
    appState: doc.app_state ?? {},
    hash: createHash('sha256').update(JSON.stringify(doc)).digest('hex'),
  }
}
