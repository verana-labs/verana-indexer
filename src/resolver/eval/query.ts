// The normaliser of the `q` search parameter and the match of a query against names and a vid

// Folds that NFKD and toLowerCase leave: full case folding of the letters that fold to more than one letter or
// to another letter than their lower case
const FOLD: Record<string, string> = { ß: 'ss', ẞ: 'ss', ς: 'σ', ſ: 's' }

// NFKD, combining marks removed, case folded
function foldText(s: string): string {
  const base = s.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase()
  return base.replace(/[ßẞςſ]/gu, (c) => FOLD[c] ?? c)
}

// A word is a maximal run of letters and digits
export function normaliseWords(s: string): string[] {
  return foldText(s).match(/[\p{L}\p{N}]+/gu) ?? []
}

export function matchesQuery(
  q: string,
  names: { service: string | null; controller: string | null },
  vid: string
): boolean {
  if (vid.includes(q)) return true
  const words = normaliseWords(q)
  if (!words.length) return false
  const pool = [...normaliseWords(names.service ?? ''), ...normaliseWords(names.controller ?? '')]
  return words.every((w) => pool.some((p) => p.startsWith(w)))
}
