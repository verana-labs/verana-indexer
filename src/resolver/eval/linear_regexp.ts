// The regular expressions of the limit in [TR-3]: only the constructs it lists, with the meaning ECMA-262 gives them
// under the `u` flag alone. A pattern within the limit always builds, and the time of a match is in proportion to the
// length of the text: a counted repetition is counted, not written out.

// A pattern with a construct the limit leaves out, or that is no ECMA-262 `u` pattern
export class OutsideLimit extends Error {}
const outside = (what: string): never => {
  throw new OutsideLimit(what)
}

type Range = [number, number]
const MAX_CP = 0x10ffff
// the counts of repetitions that enclose one another, multiplied
const MAX_PRODUCT = 1000
// what the masks that a pattern keeps take, for each character of the pattern
const MASK_WORDS = 64

// WhiteSpace and LineTerminator of ECMA-262 with Space_Separator of Unicode 16.0.0
const SPACE: Range[] = [
  [0x09, 0x0d],
  [0x20, 0x20],
  [0xa0, 0xa0],
  [0x1680, 0x1680],
  [0x2000, 0x200a],
  [0x2028, 0x2029],
  [0x202f, 0x202f],
  [0x205f, 0x205f],
  [0x3000, 0x3000],
  [0xfeff, 0xfeff],
]
const DIGIT: Range[] = [[0x30, 0x39]]
const WORD: Range[] = [
  [0x30, 0x39],
  [0x41, 0x5a],
  [0x5f, 0x5f],
  [0x61, 0x7a],
]
// `.` leaves out the line terminators
const DOT: Range[] = [
  [0, 0x09],
  [0x0b, 0x0c],
  [0x0e, 0x2027],
  [0x202a, MAX_CP],
]

function sorted(rs: Range[]): Range[] {
  const out: Range[] = []
  for (const [lo, hi] of [...rs].sort((a, b) => a[0] - b[0])) {
    const last = out[out.length - 1]
    if (last !== undefined && lo <= last[1] + 1) last[1] = Math.max(last[1], hi)
    else out.push([lo, hi])
  }
  return out
}

function complement(rs: Range[]): Range[] {
  const out: Range[] = []
  let from = 0
  for (const [lo, hi] of sorted(rs)) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  if (from <= MAX_CP) out.push([from, MAX_CP])
  return out
}

const SETS: Record<string, Range[]> = {
  d: DIGIT,
  D: complement(DIGIT),
  w: WORD,
  W: complement(WORD),
  s: SPACE,
  S: complement(SPACE),
}
const CONTROLS: Record<string, number> = { t: 0x09, n: 0x0a, v: 0x0b, f: 0x0c, r: 0x0d }

// ---- the tree of a pattern --------------------------------------------------------------------------------------

// The places of a text, as bits: between two characters, before the first, after the last, and both in an empty text
const MIDDLE = 1
const START = 2
const END = 4
const BOTH = 8
const ANYWHERE = MIDDLE | START | END | BOTH

// `empty`: the places where the node matches the empty string
type Node =
  | { kind: 'run'; empty: 0; sets: Range[][] } // one character of each set, in order
  | { kind: 'empty'; empty: number }
  | { kind: 'seq' | 'alt'; empty: number; of: Node[] }
  | { kind: 'repeat'; empty: number; of: [Node]; min: number; max: number }

function sequence(parts: Node[]): Node {
  const of: Node[] = []
  let empty = ANYWHERE
  for (const part of parts.flatMap((p) => (p.kind === 'seq' ? p.of : [p]))) {
    empty &= part.empty
    const last = of[of.length - 1]
    if (part.kind === 'run') {
      if (last?.kind === 'run') for (const set of part.sets) last.sets.push(set)
      else of.push({ ...part, sets: [...part.sets] })
    } else if (part.kind !== 'empty' || part.empty !== ANYWHERE) of.push(part)
  }
  if (of.every((part) => part.kind === 'empty')) return { kind: 'empty', empty }
  return of.length === 1 ? of[0] : { kind: 'seq', empty, of }
}

function choice(parts: Node[]): Node {
  const empty = parts.reduce((places, part) => places | part.empty, 0)
  if (parts.every((part) => part.kind === 'empty')) return { kind: 'empty', empty }
  if (parts.length === 1) return parts[0]
  return { kind: 'alt', empty, of: parts.flatMap((p) => (p.kind === 'alt' ? p.of : [p])) }
}

function repetition(body: Node, min: number, max: number): Node {
  const empty = min === 0 ? ANYWHERE : body.empty
  if (max === 0 || body.kind === 'empty') return { kind: 'empty', empty }
  if (min === 1 && max === 1) return body
  // an iteration that can be empty anywhere can be left out
  return { kind: 'repeat', empty, of: [body], min: body.empty & MIDDLE ? 0 : min, max }
}

// `product` is the largest product of the counts of the counted repetitions that enclose one another
interface Part {
  node: Node
  product: number
}

class Parser {
  private at = 0

  constructor(private readonly text: string) {}

  parse(): Node {
    const open: { choices: Part[]; parts: Part[] }[] = []
    let choices: Part[] = []
    let parts: Part[] = []
    const largest = (of: Part[]) => of.reduce((max, part) => Math.max(max, part.product), 1)
    const endOfChoice = () => {
      choices.push({ node: sequence(parts.map((part) => part.node)), product: largest(parts) })
      parts = []
    }
    const endOfGroup = (): Part => {
      endOfChoice()
      return { node: choice(choices.map((part) => part.node)), product: largest(choices) }
    }
    while (this.at < this.text.length) {
      const c = this.text[this.at]
      if (c === '(') {
        this.at++
        if (this.text[this.at] === '?' && !this.take('?:')) outside('group')
        open.push({ choices, parts })
        choices = []
        parts = []
      } else if (c === ')') {
        this.at++
        const group = endOfGroup()
        const outer = open.pop() ?? outside('unmatched )')
        choices = outer.choices
        parts = outer.parts
        parts.push(this.quantified(group))
      } else if (c === '|') {
        this.at++
        endOfChoice()
      } else if (c === '^' || c === '$') {
        this.at++
        parts.push({ node: { kind: 'empty', empty: (c === '^' ? START : END) | BOTH }, product: 1 })
      } else parts.push(this.quantified({ node: { kind: 'run', empty: 0, sets: [this.set()] }, product: 1 }))
    }
    if (open.length > 0) outside('unterminated group')
    return endOfGroup().node
  }

  private take(text: string): boolean {
    if (!this.text.startsWith(text, this.at)) return false
    this.at += text.length
    return true
  }

  // The match of a sticky expression at the current place
  private read(expression: RegExp): RegExpExecArray | null {
    expression.lastIndex = this.at
    const found = expression.exec(this.text)
    if (found !== null) this.at = expression.lastIndex
    return found
  }

  private quantified(part: Part): Part {
    const found = this.read(/(?:([*+?])|\{(\d+)(?:(,)(\d*))?\})\??/uy)
    if (found === null) return part
    const [, sign, least, comma, most] = found
    if (sign !== undefined)
      return {
        node: repetition(part.node, sign === '+' ? 1 : 0, sign === '?' ? 1 : Number.POSITIVE_INFINITY),
        product: part.product,
      }
    const min = Number(least)
    const max = comma === undefined ? min : most === '' ? Number.POSITIVE_INFINITY : Number(most)
    if (min > max) outside('counts out of order')
    // `{n}` and `{n,m}` count m, `{n,}` counts n. A count of zero leaves the others to be read by themselves
    const product = Math.max(most === '' ? min : max, 1) * part.product
    if (product > MAX_PRODUCT) outside(`counts multiply to ${product}`)
    return { node: repetition(part.node, min, max), product }
  }

  // The characters that one atom matches
  private set(): Range[] {
    if (this.take('.')) return DOT
    if (this.take('[')) return this.charClass()
    if ('*+?{}]'.includes(this.text[this.at])) outside(`a ${this.text[this.at]} alone`)
    const atom = this.atom(false)
    return typeof atom === 'number' ? [[atom, atom]] : atom
  }

  private charClass(): Range[] {
    const negated = this.take('^')
    const ranges: Range[] = []
    while (!this.take(']')) {
      if (this.at >= this.text.length) outside('unterminated class')
      const low = this.atom(true)
      const range = this.text[this.at] === '-' && this.at + 1 < this.text.length && this.text[this.at + 1] !== ']'
      if (!range) {
        ranges.push(...(typeof low === 'number' ? [[low, low] as Range] : low))
        continue
      }
      this.at++
      const high = this.atom(true)
      if (typeof low !== 'number' || typeof high !== 'number' || low > high) return outside('range')
      ranges.push([low, high])
    }
    return negated ? complement(ranges) : sorted(ranges)
  }

  // A character written as itself or as one of the escapes the limit lists, or the set of \d \w \s and their complements
  private atom(inClass: boolean): number | Range[] {
    if (!this.take('\\')) {
      const cp = this.text.codePointAt(this.at) as number
      this.at += cp > 0xffff ? 2 : 1
      return cp
    }
    const pair = this.read(/u([dD][89abAB][0-9a-fA-F]{2})\\u([dD][c-fC-F][0-9a-fA-F]{2})/uy)
    if (pair !== null)
      return (Number.parseInt(pair[1], 16) - 0xd800) * 0x400 + Number.parseInt(pair[2], 16) - 0xdc00 + 0x10000
    const hex = this.read(/x([0-9a-fA-F]{2})|u([0-9a-fA-F]{4})|u\{([0-9a-fA-F]+)\}/uy)
    if (hex !== null) {
      const cp = Number.parseInt(hex[1] ?? hex[2] ?? hex[3], 16)
      return cp <= MAX_CP ? cp : outside('code point')
    }
    const c = this.text[this.at++] ?? ''
    if (Object.hasOwn(SETS, c)) return SETS[c]
    if (Object.hasOwn(CONTROLS, c)) return CONTROLS[c]
    if (c !== '' && ('^$\\.*+?()[]{}|/'.includes(c) || (inClass && c === '-'))) return c.charCodeAt(0)
    return outside(`escape \\${c}`)
  }
}

export function withinLimit(pattern: string): boolean {
  try {
    new Parser(pattern).parse()
    return true
  } catch (e) {
    if (e instanceof OutsideLimit) return false
    throw e
  }
}

// ---- the match --------------------------------------------------------------------------------------------------

const RUN = 0
const EMPTY = 1
const SEQ = 2
const ALT = 3
const REPEAT = 4
const KINDS = { run: RUN, empty: EMPTY, seq: SEQ, alt: ALT, repeat: REPEAT }

const wordsOf = (bits: number): number => (bits + 31) >>> 5
// the bits below `n` of the word that holds bit n - 1
const lowBits = (n: number): number => (n & 31 ? (1 << (n & 31)) - 1 : -1)

// The sets of a match. The flags of the nodes say which of them hold something
let sets = new Int32Array(1024)

// All the ways to match are followed together. A way is at a node, with the number of iterations done of each counted
// repetition around the node: one number, below the product of their counts. The ways at a node are a set of such
// numbers, as bits. Nodes are in the order of the pattern, each before those inside it.
export class LinearRegExp {
  private readonly count: number
  private readonly kind: Uint8Array
  private readonly empty: Uint8Array
  private readonly end: Int32Array // the node after those inside
  private readonly parent: Int32Array
  private readonly before: Int32Array // the node before it inside the same one, or -1
  private readonly last: Int32Array // the last node directly inside, or -1
  private readonly width: Int32Array // the size of the numbers, in bits
  private readonly words: Int32Array // and in words
  private readonly entryAt: Int32Array // where the sets of the node are
  private readonly exitAt: Int32Array
  private readonly spareAt: Int32Array
  // a repetition: the iterations told apart, the first that can be the last one, and whether it has no end
  private readonly rounds: Int32Array
  private readonly least: Int32Array
  private readonly endless: Uint8Array
  // a run: its length, and its first bit in `alive` and in the masks, in words
  private readonly length: Int32Array
  private readonly bitsAt: Int32Array
  private readonly room: number // the size of `sets`

  // the code points where a set of the pattern starts or ends, and for the characters between two of them the places of
  // the runs that match them
  private readonly bounds: Int32Array
  private readonly ascii: Int32Array
  private readonly places: { ids: Range[]; bits: number[] }[] = []
  private readonly masks: (Int32Array | undefined)[] = []
  // the words left for more masks, and the place of a mask that is not kept
  private free: number
  private readonly passing: Int32Array

  // the state: the ways that enter a node, those that just left it, whether a way is inside, and where in each run
  private readonly entered: Uint8Array
  private readonly left: Uint8Array
  private readonly live: Uint8Array
  private readonly exit: Int32Array
  private readonly alive: Int32Array
  private readonly visited: Int32Array
  // whether a full call stack cut the last match short: the state then holds what that match left
  private cut = false

  constructor(pattern: string) {
    const nodes: { node: Node; parent: number; width: number }[] = []
    const open = [{ node: new Parser(pattern).parse(), parent: -1, width: 1 }]
    for (let next = open.pop(); next !== undefined; next = open.pop()) {
      const { node, width } = next
      const parent = nodes.push(next) - 1
      if (node.kind === 'run' || node.kind === 'empty') continue
      const inside = node.kind === 'repeat' ? width * roundsOf(node) : width
      for (let i = node.of.length - 1; i >= 0; i--) open.push({ node: node.of[i], parent, width: inside })
    }

    const n = nodes.length
    const ints = () => new Int32Array(n)
    const flags = () => new Uint8Array(n)
    this.count = n
    this.kind = Uint8Array.from(nodes, ({ node }) => KINDS[node.kind])
    this.empty = Uint8Array.from(nodes, ({ node }) => node.empty)
    this.parent = Int32Array.from(nodes, ({ parent }) => parent)
    this.width = Int32Array.from(nodes, ({ width }) => width)
    this.words = this.width.map(wordsOf)
    ;[this.end, this.before, this.last, this.length, this.bitsAt] = [ints(), ints(), ints(), ints(), ints()]
    ;[this.entryAt, this.exitAt, this.spareAt, this.exit, this.visited] = [ints(), ints(), ints(), ints(), ints()]
    ;[this.rounds, this.least] = [ints(), ints()]
    ;[this.endless, this.entered, this.left, this.live] = [flags(), flags(), flags(), flags()]
    this.before.fill(-1)
    this.last.fill(-1)
    for (let i = n - 1; i >= 0; i--) {
      this.end[i] = Math.max(this.end[i], i + 1)
      const parent = this.parent[i]
      if (parent < 0) continue
      this.end[parent] = Math.max(this.end[parent], this.end[i])
    }
    let room = 0
    let bits = 0
    const starts = new Set([0])
    const shared = new Map<string, { of: Range[]; bits: number[] }>()
    for (let i = 0; i < n; i++) {
      const { node, parent, width } = nodes[i]
      if (parent >= 0) {
        this.before[i] = this.last[parent]
        this.last[parent] = i
      }
      const words = wordsOf(width)
      this.entryAt[i] = room
      if (node.kind === 'run') {
        this.length[i] = node.sets.length
        this.bitsAt[i] = bits
        for (const [k, of] of node.sets.entries()) {
          const key = of.join()
          if (!shared.has(key)) shared.set(key, { of, bits: [] })
          shared.get(key)?.bits.push(bits * 32 + k)
          for (const [low, high] of of) starts.add(low).add(high + 1)
        }
        bits += wordsOf(node.sets.length)
        room += (node.sets.length + 1) * words
        continue
      }
      this.exitAt[i] = room + words
      this.spareAt[i] = room + 2 * words
      room += 3 * words
      if (node.kind !== 'repeat') continue
      this.rounds[i] = roundsOf(node)
      this.least[i] = Math.max(node.min - 1, 0)
      this.endless[i] = node.max === Number.POSITIVE_INFINITY ? 1 : 0
      room += wordsOf(width * this.rounds[i])
    }
    this.room = room
    this.alive = new Int32Array(bits)
    this.passing = new Int32Array(bits)
    this.free = MASK_WORDS * pattern.length
    this.bounds = Int32Array.from(starts).sort()
    this.ascii = Int32Array.from({ length: 128 }, (_, c) => this.search(c))
    for (const { of, bits: at } of shared.values())
      this.places.push({ ids: of.map(([low, high]) => [this.search(low), this.search(high)]), bits: at })
  }

  // Whether some part of the text matches
  test(text: string): boolean {
    if (sets.length < this.room) sets = new Int32Array(this.room)
    if (this.empty[0] & (text.length === 0 ? BOTH : START)) return true
    if (this.cut) for (const state of [this.entered, this.left, this.live, this.alive]) state.fill(0)
    this.cut = true
    let visited = 0
    let found = false
    for (let at = 0, position = 0; at < text.length && !found; position++) {
      const cp = text.codePointAt(at) as number
      // a match can start here
      if (this.kind[0] !== EMPTY) {
        sets[this.entry(0, position)] = 1
        this.entered[0] = 1
      }
      visited = this.enter(position)
      const place = position === 0 ? START : MIDDLE
      if (visited === 0 && place === MIDDLE) break
      at += cp > 0xffff ? 2 : 1
      this.consume(visited, position, cp < 128 ? this.ascii[cp] : this.search(cp))
      found = this.leave(visited, at === text.length ? END : MIDDLE)
    }
    for (let k = 0; k < visited; k++) this.forget(this.visited[k])
    this.cut = false
    return found || (text.length > 0 && (this.empty[0] & END) !== 0)
  }

  // Leads the ways to the runs they enter. Returns the number of nodes that hold a way, 0 when no run does
  private enter(position: number): number {
    const place = position === 0 ? START : MIDDLE
    let visited = 0
    let runs = 0
    for (let i = 0; i < this.count; ) {
      if (this.live[i] === 0 && this.entered[i] === 0) {
        i = this.end[i]
        continue
      }
      this.visited[visited++] = i
      if (this.kind[i] === RUN) runs++
      else if (this.kind[i] === SEQ) this.enterSequence(i, position, place)
      else if (this.kind[i] === REPEAT) this.enterRepetition(i, position, place)
      else if (this.entered[i] === 1)
        for (let c = i + 1; c < this.end[i]; c = this.end[c])
          if (this.kind[c] !== EMPTY) this.give(c, position, this.entryAt[i])
      i++
    }
    if (runs > 0) return visited
    for (let k = 0; k < visited; k++) this.forget(this.visited[k])
    return 0
  }

  // Where the ways that enter a node at a position are put. A run keeps those of its last positions, for when they leave
  private entry(i: number, position: number): number {
    if (this.kind[i] !== RUN) return this.entryAt[i]
    return this.entryAt[i] + (position % (this.length[i] + 1)) * this.words[i]
  }

  private give(i: number, position: number, from: number): number {
    const to = this.entry(i, position)
    const words = this.words[i]
    for (let k = 0; k < words; k++) sets[to + k] = sets[from + k]
    this.entered[i] = 1
    return to
  }

  private union(to: number, a: number, b: number, words: number): number {
    for (let k = 0; k < words; k++) sets[to + k] = sets[a + k] | sets[b + k]
    return to
  }

  private enterSequence(i: number, position: number, place: number): void {
    const words = this.words[i]
    let ways = this.entered[i] === 1 ? this.entryAt[i] : -1
    for (let c = i + 1; c < this.end[i]; c = this.end[c]) {
      const passes = (this.empty[c] & place) !== 0
      if (this.kind[c] === EMPTY) {
        if (!passes) ways = -1
        continue
      }
      if (ways >= 0) ways = this.give(c, position, ways)
      if (!passes) ways = -1
      if (this.left[c] === 1) ways = ways < 0 ? this.exit[c] : this.union(this.spareAt[i], ways, this.exit[c], words)
    }
  }

  private enterRepetition(i: number, position: number, place: number): void {
    const body = i + 1
    const width = this.width[i]
    const words = this.words[body]
    const to = this.entry(body, position)
    const from = this.exit[body]
    let any = 0
    // one more iteration
    if (this.left[body] === 0 || (this.rounds[i] === 1 && this.endless[i] === 0)) {
      for (let k = 0; k < words; k++) sets[to + k] = 0
    } else if (this.rounds[i] === 1) {
      for (let k = 0; k < words; k++) any |= sets[to + k] = sets[from + k]
    } else {
      const skip = width >>> 5
      const shift = width & 31
      const top = width * (this.rounds[i] - 1)
      for (let k = 0; k < words; k++) {
        let word = k >= skip ? sets[from + k - skip] << shift : 0
        if (shift > 0 && k > skip) word |= sets[from + k - skip - 1] >>> (32 - shift)
        // the last count of a repetition with no end stands for those after it
        if (this.endless[i] === 1 && k >= top >>> 5)
          word |= k === top >>> 5 ? sets[from + k] & (-1 << (top & 31)) : sets[from + k]
        if (k === words - 1) word &= lowBits(this.width[body])
        sets[to + k] = word
        any |= word
      }
    }
    // the first iteration, or a later one where those before it can be empty at the start only
    if (this.entered[i] === 1) {
      any = 1
      const last = (this.empty[body] & place) !== 0 && (this.empty[body] & MIDDLE) === 0 ? this.least[i] : 0
      for (let round = 0; round <= last; round++) this.addAt(to, words, this.entryAt[i], this.words[i], round * width)
    }
    if (any !== 0) this.entered[body] = 1
  }

  // Adds a set to another one, `shift` bits higher
  private addAt(to: number, words: number, from: number, size: number, shift: number): void {
    const skip = shift >>> 5
    const bits = shift & 31
    for (let k = 0; k < size; k++) {
      sets[to + skip + k] |= sets[from + k] << bits
      if (bits > 0 && skip + k + 1 < words) sets[to + skip + k + 1] |= sets[from + k] >>> (32 - bits)
    }
  }

  private consume(visited: number, position: number, id: number): void {
    const mask = this.maskOf(id)
    for (let v = 0; v < visited; v++) {
      const i = this.visited[v]
      let carry = this.entered[i]
      this.entered[i] = 0
      this.left[i] = 0
      this.live[i] = 0
      if (this.kind[i] !== RUN) continue
      const at = this.bitsAt[i]
      const last = this.length[i] - 1
      let any = 0
      for (let k = at; k <= at + (last >>> 5); k++) {
        const word = this.alive[k]
        this.alive[k] = ((word << 1) | carry) & mask[k]
        any |= this.alive[k]
        carry = word >>> 31
      }
      if (any === 0) continue
      this.live[i] = 1
      if (((this.alive[at + (last >>> 5)] >>> (last & 31)) & 1) === 0) continue
      this.left[i] = 1
      this.exit[i] = this.entry(i, position - last)
    }
  }

  // Finds the ways that left each node with the last character. Returns whether one left the pattern
  private leave(visited: number, place: number): boolean {
    for (let v = visited - 1; v >= 0; v--) {
      const i = this.visited[v]
      if (this.live[i] === 0 && this.kind[i] === RUN) continue
      if (this.kind[i] === REPEAT) this.leaveRepetition(i, place)
      else if (this.kind[i] !== RUN) {
        const words = this.words[i]
        for (let c = this.last[i]; c >= 0; c = this.before[c]) {
          if (this.left[c] === 1) {
            this.exit[i] =
              this.left[i] === 0 ? this.exit[c] : this.union(this.exitAt[i], this.exit[i], this.exit[c], words)
            this.left[i] = 1
          }
          if (this.kind[i] === SEQ && (this.empty[c] & place) === 0) break
        }
      }
      if (this.live[i] === 1 && this.parent[i] >= 0) this.live[this.parent[i]] = 1
    }
    return this.left[0] === 1
  }

  private leaveRepetition(i: number, place: number): void {
    const body = i + 1
    if (this.left[body] === 0) return
    if (this.rounds[i] === 1) {
      this.left[i] = 1
      this.exit[i] = this.exit[body]
      return
    }
    const least = (this.empty[body] & place) !== 0 ? 0 : this.least[i]
    const width = this.width[i]
    const to = this.spareAt[i]
    // the counts that can be the last, laid over one another by halves
    let rounds = this.rounds[i] - least
    this.lower(to, wordsOf(rounds * width), this.exit[body], this.words[body], least * width, false)
    while (rounds > 1) {
      const half = (rounds + 1) >>> 1
      this.lower(to, wordsOf(half * width), to, wordsOf(rounds * width), half * width, true)
      rounds = half
    }
    const size = this.words[i]
    sets[to + size - 1] &= lowBits(width)
    let any = 0
    for (let k = 0; k < size; k++) any |= sets[this.exitAt[i] + k] = sets[to + k]
    if (any === 0) return
    this.left[i] = 1
    this.exit[i] = this.exitAt[i]
  }

  // Writes a set `shift` bits lower, over what is there or in its place
  private lower(to: number, size: number, from: number, words: number, shift: number, over: boolean): void {
    const skip = shift >>> 5
    const bits = shift & 31
    for (let k = 0; k < size; k++) {
      let word = k + skip < words ? sets[from + k + skip] >>> bits : 0
      if (bits > 0 && k + skip + 1 < words) word |= sets[from + k + skip + 1] << (32 - bits)
      sets[to + k] = over ? sets[to + k] | word : word
    }
  }

  private forget(i: number): void {
    this.entered[i] = 0
    this.left[i] = 0
    this.live[i] = 0
    if (this.kind[i] === RUN) this.alive.fill(0, this.bitsAt[i], this.bitsAt[i] + wordsOf(this.length[i]))
  }

  // The last bound at or below a code point
  private search(cp: number): number {
    let [low, high] = [0, this.bounds.length - 1]
    while (low < high) {
      const middle = (low + high + 1) >>> 1
      if (this.bounds[middle] <= cp) low = middle
      else high = middle - 1
    }
    return low
  }

  private maskOf(id: number): Int32Array {
    const kept = this.masks[id]
    if (kept !== undefined) return kept
    const keep = this.free >= this.alive.length
    const mask = keep ? new Int32Array(this.alive.length) : this.passing.fill(0)
    for (const { ids, bits } of this.places)
      if (ids.some(([low, high]) => low <= id && id <= high)) for (const bit of bits) mask[bit >>> 5] |= 1 << (bit & 31)
    if (keep) {
      this.masks[id] = mask
      this.free -= mask.length
    }
    return mask
  }
}

// The iterations of a repetition that the ways tell apart
function roundsOf(node: { min: number; max: number }): number {
  return node.max === Number.POSITIVE_INFINITY ? Math.max(node.min, 1) : node.max
}
