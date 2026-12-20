import { recognize } from '../../trqp'
import { defineRoute } from '../framework'
import { answer } from './shared'

export default defineRoute({
  path: '/v5/trqp/v2/recognition',
  methods: ['POST'],
  rawBody: true,
  atBlockHeight: false,
  echoBlockHeight: false,
  response: 'TrqpRecognitionResponse',
  handler: (ctx) => answer(ctx, recognize),
})
