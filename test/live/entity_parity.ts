import knexFactory, { type Knex } from 'knex'

// Every entity of one database against the node at the same height (x-cosmos-block-height vs At-Block-Height):
// at each height its stored row changed, the block before, the tip and evenly spaced samples.
//   PARITY_NODE=http://127.0.0.1:1317 PARITY_API=http://127.0.0.1:3001 tsx test/live/entity_parity.ts <db>
// Env: PARITY_MIN, PARITY_MAX (height range), PARITY_SAMPLES (extra heights per entity, default 4), PARITY_HEIGHTS
// (comma list that replaces the choice), PARITY_KINDS (comma list). Host 127.0.0.1:55432 idx5/idx5 (PGHOST/PGPORT override).
const NODE = process.env.PARITY_NODE ?? 'http://127.0.0.1:1317'
const API = process.env.PARITY_API ?? 'http://127.0.0.1:3001'

type Obj = Record<string, unknown>
type Row = Record<string, string | null>

interface Target {
  kind: string
  key: string
  node: string
  api: string
  // the member of the node response and of the indexer response that holds the entity or the list
  member: string
  as?: string
  heights: number[]
  list?: boolean
  // members of the node object the indexer's object does not repeat
  drop?: string[]
}

interface Got {
  status: number
  body: Obj
}

async function get(base: string, path: string, header: string, height: number): Promise<Got> {
  const r = await fetch(`${base}${path}`, { headers: { [header]: String(height) } })
  const text = await r.text()
  try {
    return { status: r.status, body: JSON.parse(text) as Obj }
  } catch {
    return { status: r.status, body: { text } }
  }
}

// Differences the spec declares, by rule; each counted and printed once with its count
const RULES = {
  'absent-id': 'Integers: an id the VPR leaves null is 0 on the node and null in the indexer',
  'absent-text': 'Entity tables: a nullable value that is absent is null; the node renders an empty string',
  datetime: 'Datetime: the indexer renders 0, 3, 6 or 9 fraction digits',
  'deleted-entry': 'Deleted and Expired Entries: the node has removed the entry, the indexer keeps its tombstone',
  'ended-unswept': 'Deleted and Expired Entries: ended at T even while the node has not swept it',
  'pruned-proposal': 'x/group prunes a proposal once it ran or ended; the indexer keeps it',
  'proto-default': 'Proposal messages are proto JSON, which may leave out a member at its default value',
  'exact-price': 'Get Price: the product is computed exactly; the node refuses one over 256 bits',
  'former-vid': 'Get Verifiable Service by vid: a former identifier still answers with its former holders',
} as const
type Rule = keyof typeof RULES
const declared = new Map<string, number>()
const rule = (name: Rule, where: string): undefined => {
  const key = `${name} ${where}`
  declared.set(key, (declared.get(key) ?? 0) + 1)
}

const TIME = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z$/
const canonical = (v: string): string => {
  const t = TIME.exec(v)
  if (t) return `${t[1]}${(t[2] ?? '').replace(/\.?0+$/, '')}Z`
  return /^-?\d+\.\d+$/.test(v) ? v.replace(/\.?0+$/, '') : v
}

const isObj = (v: unknown): v is Obj => v !== null && typeof v === 'object' && !Array.isArray(v)

// list members are matched by their key, and by position when they carry none
const KEYS = ['address', 'delegate', 'sponsored_corporation_id', 'id', 'feeder', 'denom']
const identity = (v: unknown, at: number): string => {
  // a proposal message is matched by position, its `id` being an argument
  if (!isObj(v) || '@type' in v) return `#${at}`
  const key = KEYS.find((k) => v[k] !== undefined)
  return key ? String(v[key]) : `#${at}`
}

const isDefault = (v: unknown): boolean =>
  v === null ||
  v === '' ||
  v === '0' ||
  v === 0 ||
  v === false ||
  (typeof v === 'string' && v.endsWith('UNSPECIFIED')) ||
  (Array.isArray(v) && v.length === 0)

// every member the node renders must be in the indexer's object with the same value; the indexer may add members
function compare(kind: string, node: unknown, api: unknown, path: string, out: string[]): void {
  const where = `${kind}${path.replace(/\[[^\]]*\]/g, '[]')}`
  if (Array.isArray(node)) {
    if (!Array.isArray(api)) {
      out.push(`${path}: node ${JSON.stringify(node).slice(0, 200)} indexer ${JSON.stringify(api)?.slice(0, 200)}`)
      return
    }
    const byId = new Map(api.map((x, at) => [identity(x, at), x]))
    for (const [at, x] of node.entries()) {
      const id = identity(x, at)
      if (!byId.has(id)) out.push(`${path}[${id.slice(0, 80)}]: only on the node`)
      else compare(kind, x, byId.get(id), `${path}[${id.slice(0, 80)}]`, out)
      byId.delete(id)
    }
    for (const id of byId.keys()) out.push(`${path}[${id.slice(0, 80)}]: only in the indexer`)
    return
  }
  if (isObj(node)) {
    if (!isObj(api)) {
      out.push(`${path}: node ${JSON.stringify(node).slice(0, 200)} indexer ${JSON.stringify(api)?.slice(0, 200)}`)
      return
    }
    for (const [k, v] of Object.entries(node)) {
      if (!(k in api) && kind === 'proposal' && path.includes('.messages[') && isDefault(v))
        rule('proto-default', `${where}.${k}`)
      else if (!(k in api)) out.push(`${path}.${k}: missing in the indexer (node ${JSON.stringify(v).slice(0, 100)})`)
      else compare(kind, v, api[k], `${path}.${k}`, out)
    }
    return
  }
  if (node === api) return
  if ((node === '0' || node === 0) && api === null && /(_id|\.accepted_cgf_version)$/.test(path)) {
    rule('absent-id', where)
    return
  }
  if (node === '' && api === null) {
    rule('absent-text', where)
    return
  }
  if (typeof node === 'string' && typeof api === 'string' && canonical(node) === canonical(api)) {
    rule('datetime', where)
    return
  }
  if ((typeof node === 'number' || typeof api === 'number') && node !== null && api !== null && `${node}` === `${api}`)
    return
  out.push(`${path}: node ${JSON.stringify(node)} indexer ${JSON.stringify(api)}`)
}

const blockTimes = new Map<number, number>()
async function timeOf(height: number): Promise<number> {
  let t = blockTimes.get(height)
  if (t === undefined) {
    const r = await fetch(`${NODE}/cosmos/base/tendermint/v1beta1/blocks/${height}`)
    const body = (await r.json()) as { block: { header: { time: string } } }
    t = Date.parse(body.block.header.time)
    blockTimes.set(height, t)
  }
  return t
}

async function check(t: Target, height: number): Promise<string[]> {
  const [n, a] = await Promise.all([
    get(NODE, t.node, 'x-cosmos-block-height', height),
    get(API, t.api, 'At-Block-Height', height),
  ])
  const out: string[] = []
  const body =
    t.kind === 'price'
      ? a.body
      : (t.as ?? t.member).split('.').reduce<unknown>((o, k) => (isObj(o) ? o[k] : undefined), a.body)
  const entry = isObj(body) ? body : null
  if (t.kind === 'price' && a.status === 200 && String(n.body.message).includes('integer overflow')) {
    rule('exact-price', t.kind)
    return []
  }
  if (n.status !== 200) {
    // x/group answers "not found" with 500
    const absent = n.status === 404 || String(n.body.message).includes('not found')
    if (!absent) return a.status === n.status ? [] : [`node ${n.status}, indexer ${a.status}`]
    if (a.status === 404) return []
    if (t.kind === 'vs-by-vid' && a.body.verifiable_service === null) {
      rule('former-vid', t.kind)
      return []
    }
    if (t.kind === 'proposal' && entry) {
      rule('pruned-proposal', t.kind)
      return []
    }
    if (entry?.deleted_height && Number(entry.deleted_height) <= height) {
      rule('deleted-entry', t.kind)
      return []
    }
    return [`node 404, indexer ${a.status} ${JSON.stringify(a.body).slice(0, 200)}`]
  }
  // x/group answers an unknown group with an empty member list
  const empty = n.body[t.member]
  if (a.status === 404 && t.list && Array.isArray(empty) && empty.length === 0) return []
  if (a.status !== 200) return [`node 200, indexer ${a.status} ${JSON.stringify(a.body).slice(0, 200)}`]
  let want = t.member ? n.body[t.member] : n.body
  // the node wraps a list item: { sponsorship: {...}, active }
  if (t.list && Array.isArray(want))
    want = want.map((x: Obj) => {
      if (isObj(x.sponsorship)) return { ...x.sponsorship, active: x.active }
      return isObj(x.member) ? x.member : x
    })
  if (t.drop && isObj(want)) want = Object.fromEntries(Object.entries(want).filter(([k]) => !t.drop?.includes(k)))
  if (entry?.deleted === true || (entry?.deleted_height && Number(entry.deleted_height) <= height)) {
    const end = isObj(want) ? (want.effective_until ?? want.expires) : null
    if (typeof end === 'string' && Date.parse(end) <= (await timeOf(height))) {
      rule('ended-unswept', t.kind)
      return []
    }
    return [`node holds it, indexer says deleted at ${entry.deleted_height} (${entry.end_reason})`]
  }
  // a list of the node holds only what the chain still holds
  if (t.list && Array.isArray(want) && Array.isArray(body)) {
    const now = await timeOf(height)
    const ended = (x: Obj) => {
      const end = x.effective_until ?? x.expires
      return typeof end === 'string' && Date.parse(end) <= now
    }
    const listed = new Set(body.map(identity))
    want = want.filter((x, at) => {
      if (listed.has(identity(x, at)) || !ended(x as Obj)) return true
      rule('ended-unswept', t.kind)
      return false
    })
  }
  compare(t.kind, want, body, '', out)
  return out
}

async function heightsOf(db: Knex, table: string, columns: string[]): Promise<Map<string, [Row, number[]]>> {
  const out = new Map<string, [Row, number[]]>()
  const rows = (await db(table)
    .select([...columns, 'valid_from'])
    .orderBy('valid_from')) as Row[]
  for (const r of rows) {
    const key = columns.map((c) => r[c]).join('|')
    const at = out.get(key) ?? [r, []]
    at[1].push(Number(r.valid_from))
    out.set(key, at)
  }
  return out
}

const query = (params: Record<string, string>): string => new URLSearchParams(params).toString()

async function targets(db: Knex, pick: (changes: number[]) => number[]): Promise<Target[]> {
  const out: Target[] = []
  const add = async (
    table: string,
    columns: string[],
    build: (row: Row) => Omit<Target, 'key' | 'heights'> | Omit<Target, 'key' | 'heights'>[]
  ) => {
    for (const [key, [row, changes]] of await heightsOf(db, table, columns))
      for (const t of [build(row)].flat()) out.push({ ...t, key, heights: pick(changes) })
  }
  const one = (kind: string, node: string, api: string, member: string) => ({ kind, node, api, member })
  const many = (kind: string, node: string, api: string, member: string) => ({ kind, node, api, member, list: true })

  await add('corporation_v', ['entry_id'], (r) =>
    one(
      'corporation',
      `/co/v1/get?corporation_id=${r.entry_id}`,
      `/v5/corporation/get/${r.entry_id}?gf_data=ALL`,
      'corporation'
    )
  )
  await add('ecosystem_v', ['entry_id'], (r) =>
    one('ecosystem', `/ec/v1/get?id=${r.entry_id}`, `/v5/ecosystem/get/${r.entry_id}?gf_data=ALL`, 'ecosystem')
  )
  await add('credential_schema_v', ['entry_id'], (r) =>
    one('schema', `/cs/v1/get/${r.entry_id}`, `/v5/credential-schema/get/${r.entry_id}`, 'schema')
  )
  await add('governance_framework_version_v', ['entry_id'], (r) =>
    one('gfv', `/gf/v1/get?id=${r.entry_id}`, `/v5/governance-framework/get/${r.entry_id}`, 'version')
  )
  await add('ecosystem_acceptance_v', ['ecosystem_id', 'corporation_id'], (r) => {
    const q = query({ ecosystem_id: String(r.ecosystem_id), corporation_id: String(r.corporation_id) })
    return one('acceptance', `/gf/v1/acceptance?${q}`, `/v5/governance-framework/acceptance?${q}`, 'acceptance')
  })
  await add('verifiable_service_v', ['entry_id'], (r) =>
    one('vs', `/vs/v1/get?id=${r.entry_id}`, `/v5/verifiable-service/get/${r.entry_id}`, 'verifiable_service')
  )
  await add('verifiable_service_v', ['vid'], (r) => {
    const q = query({ vid: String(r.vid) })
    return one('vs-by-vid', `/vs/v1/get?${q}`, `/v5/verifiable-service/get?${q}`, 'verifiable_service')
  })
  await add('verifiable_service_v', ['vs_account'], (r) => {
    if (!r.vs_account) return []
    const q = query({ vs_account: r.vs_account })
    return many(
      'vs-list',
      `/vs/v1/list?${q}&response_max_size=1024`,
      `/v5/verifiable-service/list?${q}&limit=1024`,
      'verifiable_services'
    )
  })
  await add('accreditation_v', ['entry_id'], (r) =>
    one('accreditation', `/ac/v1/get?id=${r.entry_id}`, `/v5/accreditation/get/${r.entry_id}`, 'accreditation')
  )
  await add('accreditation_v', ['vs_id'], (r) =>
    many(
      'accreditation-list',
      `/ac/v1/list?vs_id=${r.vs_id}&response_max_size=1024`,
      `/v5/accreditation/list?vs_id=${r.vs_id}&limit=1024`,
      'accreditations'
    )
  )
  await add('delegate_authorization_v', ['corporation_id', 'delegate'], (r) => {
    const q = query({ corporation_id: String(r.corporation_id), delegate: String(r.delegate) })
    return one(
      'delegate',
      `/de/v1/authz/get?${q}`,
      `/v5/delegation/delegate-authorization?${q}`,
      'delegate_authorization'
    )
  })
  await add('delegate_authorization_v', ['corporation_id'], (r) =>
    many(
      'delegate-list',
      `/de/v1/authz/list?corporation_id=${r.corporation_id}&response_max_size=1024`,
      `/v5/delegation/delegate-authorizations?corporation_id=${r.corporation_id}&limit=1024`,
      'delegate_authorizations'
    )
  )
  await add('sponsorship_v', ['sponsor_corporation_id', 'sponsored_corporation_id'], (r) => {
    const q = query({
      sponsor_corporation_id: String(r.sponsor_corporation_id),
      sponsored_corporation_id: String(r.sponsored_corporation_id),
    })
    return one('sponsorship', `/de/v1/sponsorship/get?${q}`, `/v5/delegation/sponsorship?${q}`, 'sponsorship')
  })
  await add('sponsorship_v', ['sponsor_corporation_id'], (r) =>
    many(
      'sponsorship-list',
      `/de/v1/sponsorship/list?sponsor_corporation_id=${r.sponsor_corporation_id}&response_max_size=1024`,
      `/v5/delegation/sponsorships?sponsor_corporation_id=${r.sponsor_corporation_id}&limit=1024`,
      'sponsorships'
    )
  )
  await add('digest_v', ['digest'], (r) => {
    const q = query({ digest: String(r.digest) })
    return one('digest', `/di/v1/get?${q}`, `/v5/digest/get?${q}`, 'digest')
  })
  await add('exchange_rate_v', ['entry_id'], (r) =>
    one('rate', `/xr/v1/get?id=${r.entry_id}`, `/v5/exchange-rate/get?id=${r.entry_id}`, 'exchange_rate')
  )
  await add('exchange_rate_v', ['entry_id'], (r) =>
    ['1', '1234567', `1${'0'.repeat(76)}`].flatMap((amount) => {
      const pair = {
        base_asset_type: String(r.base_asset_type),
        base_asset: String(r.base_asset),
        quote_asset_type: String(r.quote_asset_type),
        quote_asset: String(r.quote_asset),
      }
      const q = query({ ...pair, amount })
      const back = query({
        base_asset_type: pair.quote_asset_type,
        base_asset: pair.quote_asset,
        quote_asset_type: pair.base_asset_type,
        quote_asset: pair.base_asset,
        amount,
      })
      return [q, back].map((p) => one('price', `/xr/v1/price?${p}`, `/v5/exchange-rate/price?${p}`, ''))
    })
  )
  await add('trust_deposit_v', ['corporation_id'], (r) =>
    one(
      'deposit',
      `/td/v1/get?corporation_id=${r.corporation_id}`,
      `/v5/trust-deposit/get/${r.corporation_id}`,
      'trust_deposit'
    )
  )
  await add('participation_trust_deposit_v', ['vs_id', 'schema_id', 'role'], (r) => {
    const q = query({ vs_id: String(r.vs_id), schema_id: String(r.schema_id), role: String(r.role) })
    return one(
      'participation',
      `/td/v1/deposit/get?${q}`,
      `/v5/trust-deposit/participation?${q}`,
      'participation_trust_deposit'
    )
  })
  await add('ecosystem_bar_v', ['ecosystem_id', 'corporation_id'], (r) => {
    const q = query({ ecosystem_id: String(r.ecosystem_id), corporation_id: String(r.corporation_id) })
    return one('bar', `/td/v1/bar/get?${q}`, `/v5/trust-deposit/bar?${q}`, 'ecosystem_bar')
  })
  await add('group_proposal_v', ['entry_id'], (r) =>
    one('proposal', `/cosmos/group/v1/proposal/${r.entry_id}`, `/v5/group/proposal/${r.entry_id}`, 'proposal')
  )
  await add('corporation_v', ['entry_id', 'policy_address'], (r) => ({
    ...one(
      'group-policy',
      `/cosmos/group/v1/group_policy_info/${r.policy_address}`,
      `/v5/group/get/${r.entry_id}`,
      'info'
    ),
    as: 'group.policy',
    drop: ['group_id', 'admin'],
  }))
  const corporationOf = new Map(
    ((await db('corporation_v').distinct('entry_id', 'policy_address')) as Row[]).map((r) => [
      r.policy_address,
      r.entry_id,
    ])
  )
  await add('group_state_v', ['group_id', 'policy_address'], (r) => {
    const corporation = corporationOf.get(r.policy_address)
    if (!corporation) return []
    const api = `/v5/group/get/${corporation}`
    return [
      { ...one('group', `/cosmos/group/v1/group_info/${r.group_id}`, api, 'info'), as: 'group', drop: ['id', 'admin'] },
      {
        ...many('group-members', `/cosmos/group/v1/group_members/${r.group_id}`, api, 'members'),
        as: 'group.members',
      },
    ]
  })
  await add('corporation_v', ['entry_id'], () => ({
    ...one('council', '/poa/v1/council', '/v5/council/get', ''),
    as: 'council',
  }))
  return out
}

async function main(): Promise<void> {
  const database = process.argv[2]
  if (!database) throw new Error('usage: entity_parity.ts <db>')
  const db = knexFactory({
    client: 'pg',
    connection: {
      host: process.env.PGHOST ?? '127.0.0.1',
      port: Number(process.env.PGPORT ?? 55432),
      user: 'idx5',
      password: 'idx5',
      database,
    },
    pool: { min: 0, max: 2 },
  })
  try {
    const state = await db('indexer_state').first('processed_height')
    const last = Math.min(Number(state.processed_height), Number(process.env.PARITY_MAX ?? Number.POSITIVE_INFINITY))
    const min = Number(process.env.PARITY_MIN ?? 1)
    const samples = Number(process.env.PARITY_SAMPLES ?? 4)
    const pick = (changes: number[]): number[] => {
      const fixed = process.env.PARITY_HEIGHTS?.split(',').map(Number)
      const all = fixed ?? [...changes.flatMap((h) => [h - 1, h]), last]
      if (!fixed)
        for (let i = 0; i < samples; i++)
          all.push(Math.round(changes[0] + ((last - changes[0]) * (i + 1)) / (samples + 1)))
      return [...new Set(all)].filter((h) => h >= min && h <= last).sort((a, b) => a - b)
    }
    const only = process.env.PARITY_KINDS?.split(',')
    const list = (await targets(db, pick)).filter((t) => !only || only.includes(t.kind))

    const jobs = list.flatMap((t) => t.heights.map((h) => [t, h] as const))
    const found = new Map<string, { count: number; first: string }>()
    let next = 0
    let failed = 0
    const worker = async () => {
      while (next < jobs.length) {
        const [t, h] = jobs[next++]
        const lines = await check(t, h)
        if (lines.length > 0) failed++
        for (const line of lines) {
          const key = `${t.kind} ${line.replace(/\[[^\]]*\]/g, '[]').replace(/(node|indexer) .*/, '$1 …')}`
          const seen = found.get(key)
          if (seen) seen.count++
          else found.set(key, { count: 1, first: `${t.key} H=${h} ${line.slice(0, 400)}` })
        }
      }
    }
    await Promise.all(Array.from({ length: 6 }, worker))
    for (const [key, v] of [...found].sort(([a], [b]) => a.localeCompare(b)))
      process.stdout.write(`DIFF ${key}  x${v.count}\n     first ${v.first}\n`)
    for (const [key, count] of [...declared].sort(([a], [b]) => a.localeCompare(b)))
      process.stdout.write(`rule ${key}  x${count}\n`)
    for (const name of new Set([...declared.keys()].map((k) => k.split(' ')[0] as Rule)))
      process.stdout.write(`rule ${name}: ${RULES[name]}\n`)
    const per = new Map<string, number>()
    for (const [t] of jobs) per.set(t.kind, (per.get(t.kind) ?? 0) + 1)
    process.stdout.write(`comparisons by kind ${JSON.stringify(Object.fromEntries(per))}\n`)
    process.stdout.write(`${jobs.length} comparisons, ${failed} differ, ${found.size} distinct differences\n`)
    if (failed > 0) process.exitCode = 1
  } finally {
    await db.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : error}\n`)
  process.exit(1)
})
