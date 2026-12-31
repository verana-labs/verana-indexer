export interface ValidatorRef {
  account: string
  valoper: string
  corporation_id: string | null
}

export const validatorRef = (account: string, valoper: string, corporationId: string | null): ValidatorRef => ({
  account,
  valoper,
  corporation_id: corporationId,
})
