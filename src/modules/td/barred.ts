// A trust deposit or a participation is barred while it has an unrepaid slash or is excluded; never stored. This is the
// test on the ledger columns, the predicate of the partial indexes.
export const BARRED_SQL = '(unrepaid_slash > 0 OR excluded)'
