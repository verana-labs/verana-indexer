// A request the profile rejects with HTTP 400
export class TrqpBadRequest extends Error {
  constructor(detail: string) {
    super(detail)
    this.name = 'TrqpBadRequest'
  }
}
