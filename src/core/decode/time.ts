const RFC3339 = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|\+00:00)$/

const NS_PER_SECOND = BigInt(1000000000)

const isLeap = (y: number) => (y % 4 === 0 && y % 100 !== 0) || y % 400 === 0
const DAYS = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]

// days since 1970-01-01 of a proleptic Gregorian date
function daysFromCivil(y: number, m: number, d: number): number {
  const yy = m <= 2 ? y - 1 : y
  const era = Math.floor(yy / 400)
  const yoe = yy - era * 400
  const doy = Math.floor((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5) + d - 1
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy
  return era * 146097 + doe - 719468
}

// RFC3339 UTC time with up to 9 fractional digits to nanoseconds since the epoch
export function parseTimeNs(rfc3339: string): bigint {
  const m = RFC3339.exec(rfc3339)
  if (!m) throw new Error(`not an RFC3339 UTC time: ${rfc3339}`)
  const [year, month, day, hour, minute, second] = m.slice(1, 7).map(Number)
  const maxDay = month === 2 && isLeap(year) ? 29 : DAYS[month - 1]
  if (month < 1 || month > 12 || day < 1 || day > maxDay || hour > 23 || minute > 59 || second > 59) {
    throw new Error(`time out of range: ${rfc3339}`)
  }
  const seconds = daysFromCivil(year, month, day) * 86400 + hour * 3600 + minute * 60 + second
  const fraction = BigInt((m[7] ?? '').padEnd(9, '0') || '0')
  return BigInt(seconds) * NS_PER_SECOND + fraction
}
