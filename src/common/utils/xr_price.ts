export function computePrice(amount: string, rate: string, rateScale: number): string {
  const scaled = BigInt(amount) * BigInt(rate)
  let divisor = BigInt(1)
  const ten = BigInt(10)
  for (let i = 0; i < rateScale; i += 1) {
    divisor *= ten
  }
  return (scaled / divisor).toString()
}
