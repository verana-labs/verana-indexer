import { GROUP_EVENT_TYPES } from '../batch/group_types'
import { attrOf } from '../batch/msg_fields'
import { cleanText, jsonText } from '../encode/sanitize'
import type { DecodedBlock, DecodedMsg, ProposalLookup, ProposalRecord, Trx } from '../types'

const MAX_CACHED = 20000

// Proposal messages: an in-memory cache over `group_proposal_messages`
export class ProposalCache {
  private cache = new Map<string, ProposalRecord>()

  readonly lookup: ProposalLookup = { proposal: (id) => this.cache.get(id) ?? null }

  clear(): void {
    this.cache.clear()
  }

  // Loads the proposals the block executes that the cache does not hold
  async load(trx: Trx, block: DecodedBlock): Promise<void> {
    const missing = new Set<string>()
    for (const tx of block.txs) {
      if (tx.code !== 0) continue
      for (const ev of tx.events) {
        if (ev.type !== GROUP_EVENT_TYPES.Exec) continue
        const id = attrOf(ev, 'proposal_id')
        if (id && !this.cache.has(id)) missing.add(id)
      }
    }
    if (missing.size === 0) return
    const rows = (await trx('group_proposal_messages').whereIn('proposal_id', [...missing])) as {
      proposal_id: string
      messages: DecodedMsg[]
      group_policy_address: string | null
    }[]
    for (const row of rows)
      this.cache.set(row.proposal_id, { messages: row.messages, policy: row.group_policy_address })
  }

  // Stores the proposals a block submitted, in id order
  async save(trx: Trx, height: number, proposals: Map<string, ProposalRecord>): Promise<void> {
    if (this.cache.size > MAX_CACHED) this.cache.clear()
    const ids = [...proposals.keys()].filter((id) => !this.cache.has(id)).sort((a, b) => Number(a) - Number(b))
    for (const id of ids) {
      const { messages, policy } = proposals.get(id) as ProposalRecord
      const text = jsonText(messages)
      await trx.raw(
        'INSERT INTO group_proposal_messages (proposal_id, messages, submitted_height, group_policy_address) VALUES (?, ?::jsonb, ?, ?) ON CONFLICT (proposal_id) DO NOTHING',
        [cleanText(id), text, String(height), policy === null ? null : cleanText(policy)]
      )
      this.cache.set(id, { messages: JSON.parse(text) as DecodedMsg[], policy })
    }
  }
}
