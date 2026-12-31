// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of the node and the API
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { getConfigForEnv } from '../../src/knexfile'
import { startApi, syncRecording } from '../helper/api_harness'
import { answerFiles, compare, type Get, type NodeAnswer } from '../helper/node_answers'
import { CREATION_FEES_DIR } from '../helper/recordings'
import type { Api } from '../spec/m1b/_harness'

const FILES = answerFiles(`${CREATION_FEES_DIR}/node-answers`)

describe('the node REST answers of a recorded chain against the API, both segments', () => {
  const name = `${(getConfigForEnv('test').connection as { database: string }).database}_creation_fees_answers`
  let api: Api
  const get: Get = async (path, height) => {
    const res = await fetch(`${api.url}${path}`, { headers: { 'At-Block-Height': String(height) } })
    const text = await res.text()
    return { status: res.status, body: text === '' ? null : JSON.parse(text) }
  }

  beforeAll(async () => {
    for (const seg of ['seg1', 'seg2']) await syncRecording(name, `${CREATION_FEES_DIR}/${seg}.jsonl.gz`)
    api = await startApi(name)
  }, 600_000)

  afterAll(async () => {
    await api?.close()
  })

  test('the answers cover both segments', () => {
    expect(FILES.map((f) => f.height)).toEqual([30, 400, 800, 1200, 1471, 1523, 1540, 1570, 1610, 1653])
  })

  test.each(FILES)('$name: every value of the node is what the API serves at that height', async ({
    height,
    answers,
  }) => {
    const found: string[] = []
    for (const a of answers) found.push(...(await compare(a, height, get)))
    expect(found).toEqual([])
  }, 600_000)

  test('a value that differs is reported', async () => {
    const { height, answers } = FILES[FILES.length - 1]
    const answer = answers.find((a) => a.path.startsWith('/co/v1/get') && a.status === 200) as NodeAnswer
    const other = { ...answer, body: { corporation: { ...answer.body.corporation, language: 'xx' } } }
    expect(await compare(other, height, get)).toEqual([`${answer.path}.language: node "xx", indexer "en"`])
  })
})
