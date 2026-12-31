// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Self-checks of the expectation builders: no API involved. Each builder gives objects of the shape the registry
// lists for M2, and the item lists of the recordings are the ones the spec's vocabulary leads to.
import { corpJson, groupJson, memberJson, proposalJson, seatJson, voteJson, vsJson, withoutId } from './_expected'
import { OBJECTS, shape, shapeProposal } from './_fixture'
import { corpItems, groupItems, lineOfExp, proposalItems, vsItems } from './_items'
import { model } from './_model'

const m = model()

describe('the builders follow the registry of M2', () => {
  it('VerifiableService', () => {
    for (const id of ['1', '16', '140']) shape(OBJECTS.vs, vsJson(m, id, 961))
  })

  it('Corporation, and the council member flag of corporations 1-3', () => {
    for (const id of ['1', '2', '3', '4', '9', '56']) shape(OBJECTS.corp, corpJson(m, id, 961))
    expect(m.corpIds(961)).toHaveLength(56)
    expect(['1', '2', '3', '4'].map((id) => corpJson(m, id, 961).council_member)).toEqual([true, true, true, false])
  })

  it('CorporationGroup and its members', () => {
    const g = groupJson(m, '4', 961)
    shape(OBJECTS.group, g)
    for (const x of g.members) expect(Object.keys(x).sort()).toEqual(['added_at', 'address', 'metadata', 'weight'])
    expect(g.members.map((x: any) => x.address)).toEqual(m.groupAt(g.group_id, 961)?.members.map((x) => x.address))
    expect(memberJson(m.groupAt('2', 961)!.members[0])).toHaveProperty('added_at')
  })

  it('Proposal and Vote', () => {
    const ids = m.proposalIds(961)
    expect(ids).toHaveLength(152)
    for (const id of ['1', '3', '20', '100']) {
      shapeProposal({ ...proposalJson(m, id, 961), messages: [] })
    }
    const v = m.votesAt(961)
    expect(v).toHaveLength(253)
    shape(OBJECTS.vote, { ...voteJson(m, v[0], 961), id: '1' })
  })

  it('ValidatorSeat of the genesis validator', () => {
    const [s] = m.seatsAt(961)
    expect(m.seatsAt(961)).toHaveLength(1)
    shape(OBJECTS.seat, { ...seatJson(m, s, 961), id: '1' })
    expect(withoutId({ id: '1', a: 1 })).toEqual({ a: 1 })
    expect(seatJson(m, s, 961).tokens).toEqual({ denom: 'uvna', amount: '1000000' })
  })
})

describe('the item lists of the recordings', () => {
  const lines = (xs: any[]) => xs.map(lineOfExp)

  it('VS 16: register, the two updates, the rotation, and the later items the recording holds too', () => {
    const l = lines(vsItems('16')).map((x) => x.split('|').slice(0, 1).concat(x.split('|').slice(3, 5)).join('|'))
    expect(l).toContain('114|vs|rotate_verifiable_identifier')
    expect(l.filter((x) => x.includes('update_verifiable_service')).map((x) => x.split('|')[0])).toEqual(['109', '110'])
    expect(l.filter((x) => x.includes('register_verifiable_service'))).toHaveLength(1)
  })

  it('entries 1-3 have a GENESIS item, entry 4 the create_corporation of block 17', () => {
    expect(vsItems('1')[0].origin).toBe('GENESIS')
    expect(vsItems('4').map((x) => `${x.height}|${x.type}`)).toEqual(['17|create_corporation'])
  })

  it('corporation 4: four group items, then the corporation, its CGF version and document, all at block 17', () => {
    const items = corpItems(m, '4')
    expect(items.filter((x) => x.height === 17).map((x) => `${x.entity_type}|${x.type}`)).toEqual([
      'GROUP|cosmos.group.v1.EventCreateGroup',
      'GROUP|cosmos.group.v1.EventCreateGroupPolicy',
      'GROUP|cosmos.group.v1.EventUpdateGroup',
      'GROUP|cosmos.group.v1.EventUpdateGroupPolicy',
      'CORPORATION|create_corporation',
      'GOVERNANCE_FRAMEWORK_VERSION|create_corporation',
      'GOVERNANCE_FRAMEWORK_DOCUMENT|create_corporation',
    ])
    expect(items.every((x) => x.height === 17)).toBe(true)
  })

  it('corporation 9: create, then update_corporation at 68 and 71', () => {
    const items = corpItems(m, '9').filter((x) => x.entity_type === 'CORPORATION')
    expect(items.map((x) => `${x.height}|${x.type}`).slice(-2)).toEqual([
      '68|update_corporation',
      '71|update_corporation',
    ])
  })

  it('corporation 1: the four GENESIS items; the council group has one GENESIS item', () => {
    expect(corpItems(m, '1').map((x) => x.entity_type)).toEqual([
      'CORPORATION',
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'GROUP',
    ])
    expect(groupItems(m, '1').map((x) => x.origin)).toEqual(['GENESIS'])
  })

  it('proposal 3 of the council: submit and votes through the proposals of the corporations', () => {
    const items = proposalItems(m, '3')
    expect(items.filter((x) => x.type?.endsWith('EventSubmitProposal'))).toHaveLength(1)
    expect(items.some((x) => x.type?.endsWith('EventVote'))).toBe(true)
  })
})
