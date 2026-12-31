import { profile } from '../../trqp'
import { defineRoute, RawBody } from '../framework'

// The descriptor file, byte for byte; it answers while the indexer is stopped
export default defineRoute({
  path: '/v5/trqp/v2/profile',
  atBlockHeight: false,
  echoBlockHeight: false,
  whenStopped: true,
  handler: () => {
    const p = profile()
    return new RawBody(p.bytes.toString('utf8'), p.contentType)
  },
})
