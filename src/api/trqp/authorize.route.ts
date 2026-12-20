import { authorize } from '../../trqp'
import { defineRoute } from '../framework'
import { answer } from './shared'

export default defineRoute({
  path: '/v5/trqp/v2/authorization',
  methods: ['POST'],
  rawBody: true,
  atBlockHeight: false,
  echoBlockHeight: false,
  response: 'TrqpAuthorizationResponse',
  handler: (ctx) => answer(ctx, authorize),
})
