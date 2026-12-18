import { afterAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { KEY_METRICS } from '../../src/modules/stats/metrics'
import { syncRecording } from '../helper/api_harness'
import { statsDatasets } from '../helper/stats_datasets'
import { allowedKeys, keysOutsideSpec } from '../helper/stats_keys'
import { oracleDifferences } from '../helper/stats_oracle'

const base = (): { database: string } => getConfigForEnv('test').connection as { database: string }

const databaseOf = (database: string): Knex => {
  const config = getConfigForEnv('test')
  return knexFactory({
    ...config,
    connection: { ...(config.connection as object), database },
    pool: { min: 0, max: 2 },
  })
}

async function drop(database: string): Promise<void> {
  const admin = databaseOf('postgres')
  try {
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [database])
  } finally {
    await admin.destroy()
  }
}

// Entries created while their participation key already held a value: they join the statistics at their creation
const JOINED = `
  SELECT a.entry_id::text AS id, a.valid_from::text AS height
  FROM accreditation_v a
  JOIN participation_metric_keys k ON k.vs_id = a.vs_id AND k.schema_id = a.schema_id AND k.role = a.role
  WHERE a.valid_from = (SELECT min(x.valid_from) FROM accreditation_v x WHERE x.entry_id = a.entry_id)
    AND COALESCE((SELECT m.value FROM entity_metric_changes m WHERE m.kind = 'PARTICIPATION_KEY' AND m.id = k.id
      AND m.metric = ANY(?) AND m.height <= a.valid_from ORDER BY m.height DESC LIMIT 1), 0) <> 0`

let joinedTotal = 0
const seen = new Set<string>()

describe('every statistic at every block of every recording, restarts included', () => {
  const datasets = statsDatasets()

  test('there are datasets', () => {
    expect(datasets.length).toBeGreaterThan(9)
  })

  test.each(datasets.map((d) => [d.name, d] as const))(
    '%s',
    async (_name, dataset) => {
      const database = `${base().database}_m7u1_${dataset.name}`.slice(0, 63)
      for (const file of dataset.files) await syncRecording(database, file)
      const db = databaseOf(database)
      try {
        expect(await keysOutsideSpec(db)).toEqual([])
        const heights = ((await db('blocks').orderBy('height').select('height')) as { height: string }[]).map((r) =>
          Number(r.height)
        )
        expect(heights.length).toBeGreaterThan(0)
        const bad: string[] = []
        for (const h of heights) {
          const diff = await oracleDifferences(db, h)
          if (diff.length > 0) bad.push(`${h}: ${diff.slice(0, 4).join('; ')}`)
          if (bad.length >= 5) break
        }
        expect(bad).toEqual([])
        // the price is written only when it changes
        const repeated = (
          await db.raw(
            `SELECT height::text FROM (SELECT height, value, lag(value) OVER (ORDER BY height) AS before
             FROM entity_metric_changes WHERE kind = 'GLOBAL' AND metric = 'fiat_value') x WHERE value = before`
          )
        ).rows
        expect(repeated).toEqual([])
        const kinds = (await db.raw('SELECT DISTINCT kind, metric FROM entity_metric_changes')).rows as {
          kind: string
          metric: string
        }[]
        for (const r of kinds) seen.add(`${r.kind}/${r.metric}`)
        const joined = (await db.raw(JOINED, [`{${KEY_METRICS.join(',')}}`])).rows as { id: string; height: string }[]
        joinedTotal += joined.length
        for (const j of joined) {
          const row = await db('stats_row')
            .where({ entity_type: 'ACCREDITATION', entity_id: j.id })
            .min('first_height as h')
            .first()
          expect([j.id, row !== undefined && Number(row.h) <= Number(j.height)]).toEqual([j.id, true])
        }
      } finally {
        await db.destroy()
        await drop(database)
      }
    },
    1800000
  )
})

// reported when run over everything
afterAll(() => {
  process.stdout.write(`entries that joined at their creation: ${joinedTotal}\n`)
  const unseen = [...allowedKeys()].filter((k) => !seen.has(k)).sort()
  process.stdout.write(`allowed keys no dataset wrote: ${unseen.join(' ')}\n`)
})
