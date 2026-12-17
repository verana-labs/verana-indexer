import { delegateRoutes } from './da_routes'
import { feeRoutes } from './fee_routes'
import { sponsorRoutes } from './sponsor_routes'

export default [...delegateRoutes, ...feeRoutes, ...sponsorRoutes]
