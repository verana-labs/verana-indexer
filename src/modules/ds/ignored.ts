// Bank and message events of the distribution payments and the burn that follow no consumer: the payments of an epoch
// are read from the ds events, which carry the amounts. They are listed so that the closed-world audit counts them as
// skipped; the settlement of an exchange reads its `transfer`s from its batch whether or not a module lists them.
export const IGNORED_EVENTS: readonly string[] = [
  'bank/burn',
  'bank/transfer',
  'bank/coin_spent',
  'bank/coin_received',
  'sdk/message',
]
