// Events of the escrow movements of onboarding no state follows: they are listed so that the closed-world audit counts
// them as skipped
export const IGNORED_EVENTS: readonly string[] = ['bank/transfer', 'bank/coin_spent', 'bank/coin_received']
