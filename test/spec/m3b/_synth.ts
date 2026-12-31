// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Edited second-segment genesis files for the behaviours the recordings do not exercise
import { readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { DATASETS } from './_recording'

const M0 = DATASETS.find((d) => d.name === 'm0')
export const [SEG1, SEG2] = M0 ? M0.files : ['', '']
export const NEW_NGF = '500'
export const NEW_DOC = '600'

export function write(dir: string, name: string, mutate: (app: any, header: any) => void): string {
  const lines = gunzipSync(readFileSync(SEG2)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  mutate(header.genesis.app_state, header)
  const file = path.join(dir, name)
  writeFileSync(file, gzipSync([JSON.stringify(header), ...lines.slice(1)].join('\n')))
  return file
}

// A second NGF version (active before the genesis time) with one document; the counters follow
export function addNgfVersion(app: any, deadline: string, acceptedBy: string[]): void {
  const gf = app.gf
  gf.versions.push({
    id: NEW_NGF,
    ecosystem_id: '0',
    corporation_id: '0',
    created: '2026-12-15T19:46:00Z',
    version: 2,
    active_since: '2026-12-15T19:46:30Z',
  })
  gf.documents.push({
    id: NEW_DOC,
    gfv_id: NEW_NGF,
    created: '2026-12-15T19:46:00Z',
    language: 'en',
    url: 'https://example.com/network-governance-framework-2.pdf',
    digest_sri: gf.documents[0].digest_sri,
  })
  gf.gfv_counter = NEW_NGF
  gf.gfd_counter = NEW_DOC
  gf.network_governance = { network_governance_framework_versions: ['1', NEW_NGF], ngf_acceptance_deadline: deadline }
  for (const c of app.co.corporations) if (acceptedBy.includes(c.id)) c.accepted_ngf_version = 2
}

// Ecosystem 14 gets the deadline `d` and a stale row, ecosystem 1 a stale row with a far deadline, ecosystem 15 an
// active version without its row, and the NGF a second version with the deadline `dn`
export function graceEdit(app: any, d: string, dn: string): void {
  const eco = (id: string) => app.ec.ecosystems.find((e: any) => e.id === id)
  eco('14').acceptance_deadline = d
  app.gf.ecosystem_acceptances.push(
    { ecosystem_id: '14', corporation_id: '5', version: 1, accepted: '2026-12-15T19:45:00Z' },
    { ecosystem_id: '1', corporation_id: '9', version: 2, accepted: '2026-12-15T19:40:00Z' }
  )
  eco('15').active_version = 3
  addNgfVersion(app, dn, ['1', '2'])
}

// New rows (a version with a document, an acceptance), different rows (a document url, an acceptance version and time)
// and a network deadline against the state the first segment leads to
export function restartEdit(app: any): void {
  const gf = app.gf
  gf.versions.push({
    id: NEW_NGF,
    ecosystem_id: '1',
    corporation_id: '0',
    created: '2026-12-15T19:46:40Z',
    version: 5,
    active_since: null,
  })
  gf.documents.push({
    id: NEW_DOC,
    gfv_id: NEW_NGF,
    created: '2026-12-15T19:46:40Z',
    language: 'en',
    url: 'https://example.com/eco1-v5.pdf',
    digest_sri: gf.documents[0].digest_sri,
  })
  gf.gfv_counter = NEW_NGF
  gf.gfd_counter = NEW_DOC
  gf.ecosystem_acceptances.push({
    ecosystem_id: '1',
    corporation_id: '9',
    version: 4,
    accepted: '2026-12-15T19:46:41Z',
  })
  gf.documents[5].url = 'https://example.com/changed.pdf'
  gf.ecosystem_acceptances[0].version = 1
  gf.ecosystem_acceptances[0].accepted = '2026-12-15T19:46:42Z'
  gf.network_governance.ngf_acceptance_deadline = '2027-01-14T19:46:45Z'
}
