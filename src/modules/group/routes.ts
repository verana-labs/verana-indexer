import { groupRoutes } from '../../api/group/get'
import { proposalRoutes } from '../../api/group/proposals'
import { voteRoutes } from '../../api/group/votes'

export default [...groupRoutes, ...proposalRoutes, ...voteRoutes]
