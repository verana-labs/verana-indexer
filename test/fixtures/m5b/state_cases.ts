const SEC = BigInt(1_000_000_000)

// Whole second 1,000 of the test chain; the block times below are offsets from it
export const T = BigInt(1_000) * SEC

// What the state of an entry reads
export interface StateInputs {
  deleted: boolean
  endReason: string | null
  effectiveFrom: bigint | null
  effectiveUntil: bigint | null
  barred: boolean
}

export interface StateCase {
  name: string
  inputs: StateInputs
  // the evaluated time, ns
  at: bigint
  expected: string
}

const live = (over: Partial<StateInputs>): StateInputs => ({
  deleted: false,
  endReason: null,
  effectiveFrom: T - 10n * SEC,
  effectiveUntil: null,
  barred: false,
  ...over,
})

// One row per priority of the state table and the edges between neighbours (L1066-1090)
export const STATE_CASES: StateCase[] = [
  ...(['REVOKED', 'SLASHED', 'WITHDRAWN', 'EXPIRED', 'GENESIS_REMOVED'] as const).map((reason) => ({
    name: `1 a deleted entry shows its end reason ${reason}, whatever its window and bars`,
    inputs: live({ deleted: true, endReason: reason, barred: true, effectiveFrom: null }),
    at: T,
    expected: reason,
  })),
  { name: '2 no effective_from is PENDING', inputs: live({ effectiveFrom: null }), at: T, expected: 'PENDING' },
  {
    name: '2 a PENDING entry is never BARRED, though its corporation is',
    inputs: live({ effectiveFrom: null, barred: true }),
    at: T,
    expected: 'PENDING',
  },
  {
    name: '3 an end at or before T is EXPIRED',
    inputs: live({ effectiveUntil: T - SEC }),
    at: T,
    expected: 'EXPIRED',
  },
  {
    name: '3 an end exactly at T is EXPIRED, the window is open until it',
    inputs: live({ effectiveUntil: T }),
    at: T,
    expected: 'EXPIRED',
  },
  {
    name: '3 a renewal that is barred and past its end is EXPIRED, row 3 before row 4',
    inputs: live({ effectiveUntil: T - SEC, barred: true }),
    at: T,
    expected: 'EXPIRED',
  },
  {
    name: '4 barred inside the window is BARRED',
    inputs: live({ effectiveUntil: T + 5n * SEC, barred: true }),
    at: T,
    expected: 'BARRED',
  },
  {
    name: '4 barred before the window opens is BARRED, row 4 before row 5',
    inputs: live({ effectiveFrom: T + 5n * SEC, barred: true }),
    at: T,
    expected: 'BARRED',
  },
  { name: '5 a start after T is FUTURE', inputs: live({ effectiveFrom: T + SEC }), at: T, expected: 'FUTURE' },
  { name: '6 a start exactly at T is ACTIVE', inputs: live({ effectiveFrom: T }), at: T, expected: 'ACTIVE' },
  { name: '6 an open window with no end is ACTIVE', inputs: live({}), at: T, expected: 'ACTIVE' },
  {
    name: '6 an open window with a later end is ACTIVE',
    inputs: live({ effectiveUntil: T + 60n * SEC }),
    at: T,
    expected: 'ACTIVE',
  },
  {
    name: 'whole seconds: a start in the next second is FUTURE at T plus 900 ms, as the node compares now.Unix()',
    inputs: live({ effectiveFrom: T + SEC }),
    at: T + 900_000_000n,
    expected: 'FUTURE',
  },
  {
    name: 'whole seconds: an end in the current second is EXPIRED at T plus 900 ms',
    inputs: live({ effectiveUntil: T }),
    at: T + 900_000_000n,
    expected: 'EXPIRED',
  },
  {
    name: 'whole seconds: an end in the next second is still ACTIVE at T plus 900 ms',
    inputs: live({ effectiveUntil: T + SEC }),
    at: T + 900_000_000n,
    expected: 'ACTIVE',
  },
]
