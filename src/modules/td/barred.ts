// A trust deposit or a participation is barred while it has an unrepaid slash or is excluded; never stored. The one
// definition of the test, on the ledger columns, also the predicate of the partial indexes.
export const barredSql = (alias?: string): string => {
  const p = alias ? `${alias}.` : ''
  return `(${p}unrepaid_slash > 0 OR ${p}excluded)`
}

export const BARRED_SQL = barredSql()
