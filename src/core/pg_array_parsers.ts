import { types } from 'pg'

const TEXT_ARRAY = 1009
const INT8_ARRAY = 1016
const SPECIAL = /["\\{}]|NULL/

type Parser = (value: string) => unknown

// A flat array without quotes, escapes or nulls is its elements split on commas; anything else goes to the stock parser
export function fastArrayParser(stock: Parser): Parser {
  return (value) => {
    const n = value ? value.length : 0
    if (n < 2 || value.charCodeAt(0) !== 123 || value.charCodeAt(n - 1) !== 125) return stock(value)
    if (n === 2) return []
    const body = value.slice(1, n - 1)
    return SPECIAL.test(body) ? stock(value) : body.split(',')
  }
}

let installed = false

// text[] and int8[] are most of the arrays the indexer reads; the stock parser costs a call per character
export function installFastArrayParsers(): void {
  if (installed) return
  installed = true
  for (const oid of [TEXT_ARRAY, INT8_ARRAY])
    types.setTypeParser(oid, fastArrayParser(types.getTypeParser(oid, 'text')))
}
