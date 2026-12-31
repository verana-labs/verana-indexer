import * as dotenv from 'dotenv'
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'

const resolveModuleDir = () => {
  if (typeof __dirname === 'string') {
    return __dirname
  }

  try {
    // biome-ignore lint/security/noGlobalEval: indirect eval is required to read import.meta without breaking the CJS build output
    const meta = (0, eval)('import.meta') as { url?: string }
    if (meta && meta.url) {
      return path.dirname(fileURLToPath(meta.url))
    }
  } catch {
    // ignore, will fall back below
  }

  return process.cwd()
}

const discoverSearchRoots = () => {
  const moduleDir = resolveModuleDir()

  return Array.from(
    new Set([
      process.cwd(),
      path.resolve(process.cwd(), '..'),
      path.resolve(process.cwd(), '../..'),
      moduleDir,
      path.resolve(moduleDir, '..'),
      path.resolve(moduleDir, '../..'),
      path.resolve(moduleDir, '../../..'),
    ])
  )
}

// Names that set the same thing: a default for one must not shadow an explicit value of another
const ALIASES: string[][] = [['CHAIN_RPC', 'RPC_ENDPOINT']]

const readEnvFile = (filePath: string): Record<string, string> | undefined => {
  if (!fs.existsSync(filePath)) {
    return undefined
  }

  const normalized = fs
    .readFileSync(filePath, { encoding: 'utf8' })
    .split(/\r?\n/)
    .map((line) => line.trimStart())
    .join('\n')

  return dotenv.parse(normalized)
}

// A value from `.env` is explicit; the example files only fill what is still unset
export const loadEnvFiles = (env: NodeJS.ProcessEnv = process.env, roots: string[] = discoverSearchRoots()) => {
  const files = (names: string[]) => roots.flatMap((rootDir) => names.map((name) => path.resolve(rootDir, name)))
  const apply = (filePaths: string[], defaults: boolean) => {
    filePaths.forEach((filePath) => {
      const parsed = readEnvFile(filePath)
      if (!parsed) {
        return
      }
      Object.entries(parsed).forEach(([key, value]) => {
        if (env[key] !== undefined) {
          return
        }
        const group = ALIASES.find((names) => names.includes(key))
        if (defaults && group?.some((name) => env[name] !== undefined)) {
          return
        }
        env[key] = value
      })
    })
  }

  apply(files(['.env']), false)
  apply(files(['.env.example', 'docker.env']), true)
}
