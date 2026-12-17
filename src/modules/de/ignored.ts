// Fee-path events no state follows; the closed-world audit counts them as skipped
export const IGNORED_EVENTS: readonly string[] = ['feegrant/prune_feegrant']
