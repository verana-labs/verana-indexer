import { apiConfig } from '../../../../src/api/config'
import { createApiServer } from '../../../../src/api/server'
import groupRoutes from '../../../../src/modules/group/routes'
import type { TestDb } from '../../core/harness'
import type { Row } from './scenario'

export interface GroupApi {
  get(path: string, headers?: Record<string, string>): Promise<{ status: number; json: Row }>
  close(): Promise<void>
}

export async function openGroupApi(s: { t: TestDb }): Promise<GroupApi> {
  const api = createApiServer({
    db: s.t.db,
    routes: groupRoutes,
    config: apiConfig({}, { requestTimeoutMs: 5000, retryAfterSeconds: 5, cors: undefined }),
  })
  const port = await api.listen(0, '127.0.0.1')
  return {
    async get(path, headers = {}) {
      const res = await fetch(`http://127.0.0.1:${port}${path}`, { headers })
      return { status: res.status, json: (await res.json()) as Row }
    },
    async close() {
      await api.close()
    },
  }
}
