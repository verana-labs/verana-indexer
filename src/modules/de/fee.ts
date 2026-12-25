import { grantFeeAllowance, revokeFeeAllowance } from './fee_rows'
import { seedFeeGrants } from './fee_seed'
import { onFee } from './on_fee'
import type { DeUnit } from './unit'
import { vsAccountAuthorization } from './vs_items'

// Fee grants and fee payments; the sponsorship unit owns the grants of a sponsorship
export const feeUnit: DeUnit = {
  handlers: {
    'de/grant_fee_allowance': grantFeeAllowance,
    'de/revoke_fee_allowance': revokeFeeAllowance,
    'de/set_vs_account_authorization': vsAccountAuthorization,
    'de/revoke_vs_account_authorization': vsAccountAuthorization,
  },
  onFee,
  seed: seedFeeGrants,
}
