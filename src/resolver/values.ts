import { toNs } from '../core/types'

// Column values of the resolver tables, read the same way everywhere
export const text = (v: unknown): string | null => (v === null || v === undefined ? null : String(v))
export const ns = (v: unknown): bigint | null => (v === null || v === undefined ? null : toNs(v as string))
