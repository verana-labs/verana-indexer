import { encodeCoins } from '../../core/encode'
import { asChainProxy, createDeadline, type Deadline } from '../../core/proxy'
import type { Coin } from '../../core/types'
import type { RouteCtx } from '../framework'

// Time kept for the rest of the response after the balances
const RENDER_MARGIN_MS = 500

interface Page {
  balances?: { denom?: unknown; amount?: unknown }[]
  pagination?: { next_key?: string | null }
}

// What is left of the request, less the time to render the answer
const balanceDeadline = (ctx: RouteCtx): Deadline =>
  createDeadline(Math.max(0, Math.floor(ctx.deadlineAt - Date.now() - RENDER_MARGIN_MS)))

// The spendable balance of an account at the response block, every page; null when the node does not answer in time
export async function spendableOf(
  ctx: RouteCtx,
  address: string,
  deadline: Deadline = balanceDeadline(ctx)
): Promise<Coin[] | null> {
  const proxy = asChainProxy(ctx.proxy)
  if (!proxy) return null
  const coins: Coin[] = []
  let key: string | null = null
  for (;;) {
    if (deadline.expired()) return null
    const query: string = key === null ? '' : `?pagination.key=${encodeURIComponent(key)}`
    const answer: Page | null = await proxy.client.get<Page>(
      `/cosmos/bank/v1beta1/spendable_balances/${address}${query}`,
      ctx.height,
      { deadline }
    )
    if (answer === null || !Array.isArray(answer.balances)) return null
    for (const b of answer.balances) coins.push({ denom: String(b.denom), amount: String(b.amount) })
    const next = answer.pagination?.next_key ?? null
    if (next === null || next === '') return encodeCoins(coins)
    // a key that repeats would never end
    if (next === key) return null
    key = next
  }
}

// The balances of some accounts, as many node calls at a time as the proxy allows; an account the node did not answer
// for is null
export async function spendableOfAll(ctx: RouteCtx, addresses: string[]): Promise<Map<string, Coin[] | null>> {
  const unique = [...new Set(addresses)]
  const out = new Map<string, Coin[] | null>()
  const deadline = balanceDeadline(ctx)
  let next = 0
  const worker = async (): Promise<void> => {
    while (next < unique.length) {
      const address = unique[next++]
      out.set(address, await spendableOf(ctx, address, deadline))
    }
  }
  await Promise.all(
    Array.from({ length: Math.min(asChainProxy(ctx.proxy)?.client.concurrency ?? 1, unique.length) }, worker)
  )
  return out
}
