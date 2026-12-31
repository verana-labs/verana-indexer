// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The reader and model of this suite against the node's own export at height 918: the model at 918 holds what the
// chain held, so a mistake of the reader shows here and not as a failure of the indexer.
import { exportGenesis, model } from './_model'
import { parseNs, renderNs } from './_recording'

const m = model()
const exp = exportGenesis()
const H = 918
const t = (raw: string) => renderNs(parseNs(raw))

describe('oracle: the model at 918 equals the export of the chain at 918', () => {
  it('53 corporations with the same fields', () => {
    expect(m.corpIds(H)).toHaveLength(53)
    for (const c of exp.app_state.co.corporations) {
      expect({ ...m.corpAt(c.id, H), creation_fee: undefined }).toEqual({
        id: c.id,
        policy_address: c.policy_address,
        created: c.created,
        language: c.language,
        vs_id: c.vs_id,
      })
    }
  })

  it('141 verifiable services with the same fields (creation fee aside)', () => {
    const list = exp.app_state.vs.verifiable_services
    expect(m.vsIds(H)).toHaveLength(list.length)
    const budgets = new Map<string, unknown>(
      (exp.app_state.vs.vs_account_budgets ?? []).map((b: any) => [String(b.vs_id), b.spend_limit])
    )
    for (const v of list) {
      const s: any = m.vsAt(v.id, H)
      const spend_limit = budgets.get(String(v.id)) ?? []
      const aside = { creation_fee: undefined, reserved_vid: undefined }
      expect({ ...s, ...aside }).toEqual({ ...v, spend_limit, ...aside, period: v.period ?? null })
    }
  })

  it('vid_history: one open row per entry holds its exported vid', () => {
    const open = m.rowsAt(H).filter((r) => r.current)
    const byVs = new Map(open.map((r) => [r.vs_id, r.vid]))
    for (const v of exp.app_state.vs.verifiable_services) expect(byVs.get(v.id)).toBe(v.vid)
    expect(open).toHaveLength(exp.app_state.vs.verifiable_services.length)
  })

  it('anchored groups: version, weight, metadata, times, members and policy', () => {
    const g = exp.app_state.group
    const anchored = g.groups.filter((x: any) => m.groupAt(x.id, H))
    // 53 corporation groups and the council group; the plain group 20 anchors nothing
    expect(anchored).toHaveLength(54)
    expect(m.groupAt('20', H)).toBeNull()
    for (const x of anchored) {
      const mine = m.groupAt(x.id, H) as any
      const policy = g.group_policies.find((p: any) => p.group_id === x.id)
      expect({
        version: String(mine.version),
        total_weight: mine.total_weight,
        metadata: mine.metadata,
        created_at: mine.created_at,
      }).toEqual({
        version: x.version,
        total_weight: x.total_weight,
        metadata: x.metadata,
        created_at: t(x.created_at),
      })
      expect(mine.policy.address).toBe(policy.address)
      expect(String(mine.policy.version)).toBe(policy.version)
      expect(mine.policy.decision_policy).toEqual(policy.decision_policy)
      expect(mine.policy.metadata).toBe(policy.metadata)
      expect(mine.policy.created_at).toBe(t(policy.created_at))
      const members = g.group_members
        .filter((y: any) => y.group_id === x.id)
        .map((y: any) => ({ ...y.member, added_at: t(y.member.added_at) }))
        .sort((a: any, b: any) => (a.address < b.address ? -1 : 1))
      expect(mine.members).toEqual(members)
    }
  })

  it('the 22 proposals of anchored policies: status, tally, times, versions, messages', () => {
    const list = exp.app_state.group.proposals.filter((p: any) => m.proposalAt(p.id, H))
    expect(list).toHaveLength(22)
    // the four proposals of the plain group are not tracked
    expect(exp.app_state.group.proposals.filter((p: any) => !m.proposalAt(p.id, H))).toHaveLength(4)
    for (const p of list) {
      const mine = m.proposalAt(p.id, H) as any
      expect({
        group_policy_address: mine.group_policy_address,
        metadata: mine.metadata,
        proposers: mine.proposers,
        submit_time: mine.submit_time,
        group_version: String(mine.group_version),
        group_policy_version: String(mine.group_policy_version),
        status: mine.status,
        final_tally_result: mine.final_tally_result,
        voting_period_end: mine.voting_period_end,
        executor_result: mine.executor_result,
        title: mine.title,
        summary: mine.summary,
        types: mine.messages.map((x: any) => x['@type']),
      }).toEqual({
        group_policy_address: p.group_policy_address,
        metadata: p.metadata,
        proposers: p.proposers,
        submit_time: t(p.submit_time),
        group_version: p.group_version,
        group_policy_version: p.group_policy_version,
        status: p.status,
        final_tally_result: p.final_tally_result,
        voting_period_end: t(p.voting_period_end),
        executor_result: p.executor_result,
        title: p.title,
        summary: p.summary,
        types: p.messages.map((x: any) => x['@type']),
      })
    }
  })

  it('the validator seat: seated, tokens of the staking genesis, not jailed', () => {
    const seats = m.seatsAt(H)
    expect(seats).toHaveLength(1)
    const v = exp.app_state.staking.validators[0]
    expect(seats[0].valoper).toBe(v.operator_address)
    expect(seats[0].jailed).toBe(v.jailed)
    expect(seats[0].tokens.amount).toBe(v.tokens)
  })

  it('after 918 the model carries the restart segment: 3 more corporations, the proposals of block 919 on', () => {
    expect(m.corpIds(961)).toHaveLength(56)
    expect(m.vsIds(961).length).toBeGreaterThan(m.vsIds(918).length)
  })
})
