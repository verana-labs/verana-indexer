// The change envelopes of a block for a selector and the channels asked for: the one code path of the stream and of
// List Changes
import { encodeTimeNs } from '../../core/encode'
import type { Channel } from '../../resolver/stream'
import {
  bitsOf,
  type PairEnvelope,
  renderEnvelope,
  type Subscribed,
  stable,
  type WireEnvelope,
} from '../../resolver/stream'
import { badRequest } from '../framework/errors'
import type { RouteCtx } from '../framework/route'
import {
  accountList,
  boolParam,
  channelList,
  depositChannelList,
  didList,
  heightParam,
  idParam,
  limitParam,
  p,
  schemaIdList,
} from './params'
import { Selection, select } from './selection'
import type { Selector, VtPorts, VtView } from './types'

export const isEmptySelector = (s: Selector): boolean =>
  s.dids === undefined && s.corporationId === undefined && s.vsAccounts === undefined && s.schemaIds === undefined

// What one block gives to every subscription: its stored envelopes and its views, each read once
export class BlockData {
  private envs: Promise<PairEnvelope[]> | null = null
  private readonly selections = new Map<string, Promise<Selection>>()
  private readonly reach = new Map<string, Promise<boolean>>()
  private views: Promise<{ prev: VtView | null; cur: VtView }> | null = null

  constructor(
    private readonly ports: VtPorts,
    readonly height: number
  ) {}

  envelopes(): Promise<PairEnvelope[]> {
    this.envs ??= this.ports.envelopesAt(this.height)
    return this.envs
  }

  pair(): Promise<{ prev: VtView | null; cur: VtView }> {
    this.views ??= (async () => ({ prev: await this.previous(), cur: await this.ports.viewAt(this.height) }))()
    return this.views
  }

  // null when the block before is not indexed (the first block of a segment that follows a gap)
  private async previous(): Promise<VtView | null> {
    try {
      return await this.ports.viewAt(this.height - 1)
    } catch (error) {
      if (error instanceof RangeError) return null
      throw error
    }
  }

  // some envelope of the block belongs to an entry the selector selects or to one of its issuers
  private async reached(selector: Selector, envs: PairEnvelope[]): Promise<boolean> {
    const key = stable(selector)
    let known = this.reach.get(key)
    if (!known) {
      known = this.ports
        .issuerReach(selector, this.height, [...new Set(envs.map((e) => e.vsId))])
        .then((ids) => ids.length > 0)
      this.reach.set(key, known)
    }
    return known
  }

  async changes(selector: Selector, channels: Subscribed): Promise<WireEnvelope[]> {
    const envs = await this.envelopes()
    if (envs.length === 0) return []
    let chosen: Selection | null = null
    if (!isEmptySelector(selector)) {
      if (selector.includeIssuers === true && !(await this.reached(selector, envs))) return []
      const key = stable(selector)
      let known = this.selections.get(key)
      if (!known) {
        known = this.pair().then(({ prev, cur }) => select(prev, cur, selector))
        this.selections.set(key, known)
      }
      chosen = await known
    }
    const out: WireEnvelope[] = []
    for (const e of envs) {
      if (chosen && !chosen.has(e)) continue
      const wire = renderEnvelope(e, channels)
      if (wire) out.push(wire)
    }
    return out
  }
}

export const timeText = (ns: bigint): string => encodeTimeNs(ns, 'sub')

// Candidate blocks per statement of the scan that follows the evaluator
const CHUNK = 250

export interface ListChangesParams extends Selector {
  fromBlock: number
  channels?: Channel[]
  includeDepositChanges?: DepositChannel[]
  limit?: number
}

export type DepositChannel = 'corporation' | 'accreditations'

// A channel outside `channels` is ignored
export function subscribedOf(
  channels: readonly Channel[] | undefined,
  deposit: readonly DepositChannel[] = []
): Subscribed {
  const all: readonly Channel[] = channels ?? [
    'trust',
    'identifiers',
    'credentials',
    'corporation',
    'accreditations',
    'ecosystems',
    'presentations',
    'services',
    'statistics',
    'service',
  ]
  const out: Subscribed = {}
  for (const c of all) out[c] = (deposit as readonly string[]).includes(c) ? { includeDepositChanges: true } : true
  return out
}

export async function listChanges(
  ports: VtPorts,
  params: ListChangesParams,
  current: number
): Promise<Record<string, unknown>> {
  if (params.fromBlock > current + 1) throw badRequest(`fromBlock is above the current block ${current} plus one`)
  const limit = params.limit ?? 100
  const channels = subscribedOf(params.channels, params.includeDepositChanges)
  const bits = bitsOf(channels)
  const { fromBlock: _f, channels: _c, includeDepositChanges: _d, limit: _l, ...selector } = params
  const page =
    selector.includeIssuers === true && !isEmptySelector(selector)
      ? await scanBlocks(ports, selector, channels, bits, params.fromBlock, current, limit)
      : await sqlBlocks(ports, selector, channels, bits, params.fromBlock, current, limit)
  return {
    currentBlock: String(current),
    fromBlock: String(params.fromBlock),
    blocks: page.blocks,
    nextFromBlock: page.next === null ? null : String(page.next),
  }
}

interface Page {
  blocks: { block: string; blockTime: string; ecsWhitelistFromHeight: string; changes: WireEnvelope[] }[]
  next: number | null
}

// The blocks the database selects, rendered for the channels
async function sqlBlocks(
  ports: VtPorts,
  selector: Selector,
  channels: Subscribed,
  bits: readonly string[],
  from: number,
  current: number,
  limit: number
): Promise<Page> {
  const found = await ports.changedBlocks(selector, bits, from, current, limit)
  const ecsFrom = await ports.ecsFromHeights(found.blocks.map((b) => b.height))
  const blocks: Page['blocks'] = []
  for (const [i, b] of found.blocks.entries()) {
    const changes = b.envelopes.flatMap((e) => renderEnvelope(e, channels) ?? [])
    if (changes.length > 0) {
      const ecsWhitelistFromHeight = String(ecsFrom[i])
      blocks.push({ block: String(b.height), blockTime: timeText(b.timeNs), ecsWhitelistFromHeight, changes })
    }
  }
  return { blocks, next: found.next }
}

// The blocks the database says can hold a selected envelope, then the evaluator: the selection of `includeIssuers`
// follows the credentials each block relies on
async function scanBlocks(
  ports: VtPorts,
  selector: Selector,
  channels: Subscribed,
  bits: readonly string[],
  from: number,
  current: number,
  limit: number
): Promise<Page> {
  const changesAt = (h: number): Promise<WireEnvelope[]> => new BlockData(ports, h).changes(selector, channels)
  const blocks: Page['blocks'] = []
  let at = from
  while (at <= current) {
    const heights = await ports.heightsWithEnvelopes(at, current, CHUNK, bits, selector)
    if (heights.length === 0) break
    const ecsFrom = await ports.ecsFromHeights(heights)
    for (const [i, h] of heights.entries()) {
      const changes = await changesAt(h)
      if (changes.length === 0) continue
      if (blocks.length === limit) return { blocks, next: h }
      const ecsWhitelistFromHeight = String(ecsFrom[i])
      blocks.push({ block: String(h), blockTime: timeText(await ports.timeOf(h)), ecsWhitelistFromHeight, changes })
    }
    // fewer than a chunk: the scan reached the end of the range
    if (heights.length < CHUNK) break
    at = heights[heights.length - 1] + 1
  }
  return { blocks, next: null }
}

export const changesParams = () => [
  p('fromBlock', heightParam, true),
  p('dids', didList),
  p('corporationId', idParam),
  p('vsAccounts', accountList),
  p('schemaIds', schemaIdList),
  p('includeIssuers', boolParam),
  p('channels', channelList),
  p('includeDepositChanges', depositChannelList),
  p('limit', limitParam(1, 1000)),
]

export const changesHandler =
  (portsFor: (ctx: RouteCtx) => VtPorts) =>
  (ctx: RouteCtx): Promise<Record<string, unknown>> =>
    listChanges(portsFor(ctx), ctx.params as ListChangesParams, ctx.height)
