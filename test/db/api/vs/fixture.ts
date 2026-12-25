import path from 'node:path'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { type ApiFixture, openApiFixture } from '../harness'

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5')

// The recorded segments applied with every module, then the real routes over the same database
export async function openVsFixture(): Promise<ApiFixture> {
  const files = ['seg1-cut.jsonl.gz', 'seg1-gap.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(fixtures, f))
  return openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}
