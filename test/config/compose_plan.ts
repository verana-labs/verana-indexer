import { execFile } from 'node:child_process'
import path from 'node:path'

export const COMPOSE_FILE = 'docker/docker-compose.yml'

const CONTAINER_NAMES: Record<string, string> = { psql: 'psql_erascope', redis: 'redis_erascope' }

const EXTERNAL_DB_KEYS = ['TEST_DB_HOST', 'TEST_DB_PORT', 'TEST_DB_NAME', 'TEST_DB_USER'] as const

export function externalDbKeys(env: NodeJS.ProcessEnv): string[] {
  return EXTERNAL_DB_KEYS.filter((key) => env[key])
}

export type ComposePlan = { services: string[]; project: string }

export function composeProjectOf(composeFile: string = COMPOSE_FILE): string {
  return path.basename(path.dirname(path.resolve(composeFile)))
}

export function inspectProject(container: string): Promise<string | null> {
  return new Promise((resolve) => {
    execFile(
      'docker',
      ['inspect', '-f', '{{index .Config.Labels "com.docker.compose.project"}}', container],
      (error, stdout) => resolve(error ? null : stdout.trim())
    )
  })
}

// Services compose may start; none when any TEST_DB_HOST/PORT/NAME/USER is set. Refuses a fixed container name owned by another project.
export async function planCompose(
  env: NodeJS.ProcessEnv,
  inspect: (container: string) => Promise<string | null> = inspectProject,
  composeFile: string = COMPOSE_FILE
): Promise<ComposePlan> {
  const project = composeProjectOf(composeFile)
  if (externalDbKeys(env).length > 0) return { services: [], project }

  const services = env.TEST_REDIS_URL ? ['psql'] : ['psql', 'redis']
  for (const service of services) {
    const container = CONTAINER_NAMES[service]
    const owner = await inspect(container)
    if (owner !== null && owner !== project) {
      throw new Error(
        `Container "${container}" already exists and belongs to ${owner ? `compose project "${owner}"` : 'no compose project'}, not "${project}". ` +
          'Refusing to start it. Point the suite at it with TEST_DB_HOST / TEST_REDIS_URL, or remove the container.'
      )
    }
  }
  return { services, project }
}
