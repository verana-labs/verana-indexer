import type { DecodedBlock, DecodedMsg, DecodedTx, ProposalRecord } from '../types'
import { GROUP_EVENT_TYPES, GROUP_MSG_TYPES } from './group_types'
import { AUTHZ_EXEC, attrOf, isExecTry, policyOf } from './msg_fields'

const SUCCESS = 'PROPOSAL_EXECUTOR_RESULT_SUCCESS'

// Proposal id -> messages and executing policy, for every MsgSubmitProposal the block ran (direct, under authz, or nested in an
// executed proposal), paired in order with its EventSubmitProposal
export function captureProposals(block: DecodedBlock): Map<string, ProposalRecord> {
  const out = new Map<string, ProposalRecord>()
  for (const tx of block.txs) captureTx(tx, out)
  return out
}

function captureTx(tx: DecodedTx, out: Map<string, ProposalRecord>): void {
  if (tx.code !== 0) return
  const byIndex = new Map<number, DecodedTx['events']>()
  for (const ev of tx.events) {
    if (ev.msgIndex === null) continue
    const list = byIndex.get(ev.msgIndex)
    if (list) list.push(ev)
    else byIndex.set(ev.msgIndex, [ev])
  }
  tx.messages.forEach((msg, index) => {
    const events = byIndex.get(index)
    if (!events) return
    const submitted = events.filter((e) => e.type === GROUP_EVENT_TYPES.SubmitProposal)
    if (submitted.length === 0) return
    const ids = submitted.map((e) => attrOf(e, 'proposal_id'))
    const results = new Map<string, string | null>()
    for (const e of events) {
      if (e.type === GROUP_EVENT_TYPES.Exec) results.set(attrOf(e, 'proposal_id') ?? '', attrOf(e, 'result'))
    }
    let next = 0
    const walk = (m: DecodedMsg): void => {
      if (m.typeUrl === AUTHZ_EXEC) {
        for (const child of m.inner ?? []) walk(child)
      } else if (m.typeUrl === GROUP_MSG_TYPES.SubmitProposal) {
        const id = ids[next++]
        if (!id) return
        out.set(id, { messages: m.inner ?? [], policy: policyOf(m) })
        if (isExecTry(m) && results.get(id) === SUCCESS) for (const child of m.inner ?? []) walk(child)
      }
    }
    walk(msg)
  })
}
