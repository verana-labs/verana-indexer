// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Reading a whole history and comparing it with the items the recordings give.
import { at, expectOk, get } from '../m1b/_http'
import { type Fx } from './_fixture'
import { type Exp, inM2, lineOf, lineOfExp } from './_items'

// Every item of a history method, oldest first, in one page
export async function whole(fx: Fx, path: string, query = '', h?: number): Promise<any> {
  const q = ['sort=id', 'limit=1024', query].filter(Boolean).join('&')
  return expectOk(await get(fx.api, `${path}?${q}`, h === undefined ? {} : at(h)))
}

// The order of the items of one event (and of the GENESIS items of a segment) over several entities is not stated by the
// spec: lines of one event are compared as a set, events in order
function canon(lines: string[]): string[] {
  const out: string[] = []
  let run: string[] = []
  let key = ''
  const flush = () => out.push(...run.sort())
  for (const l of lines) {
    const k = l.split('|').slice(0, 5).join('|')
    if (k !== key) {
      flush()
      run = []
      key = k
    }
    run.push(l)
  }
  flush()
  return out
}

// The M2 items of the page are exactly the expected ones, events in order
export function expectItems(activity: any[], want: Exp[], upTo = 961): any[] {
  const got = activity.filter((i) => inM2(i))
  const exp = want.filter((e) => e.height <= upTo)
  expect(canon(got.map(lineOf))).toEqual(canon(exp.map(lineOfExp)))
  return got
}
