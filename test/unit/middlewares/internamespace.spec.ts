import { ServiceBroker } from 'moleculer'
import InterNamespaceMiddleware from '../../../src/middlewares/internamespace'

describe('inter-namespace middleware', () => {
  test('only the outer broker handles SIGTERM, so the services stop before the process exits', async () => {
    const before = process.listeners('SIGTERM').length
    const broker = new ServiceBroker({
      logger: false,
      namespace: 'outer',
      middlewares: [InterNamespaceMiddleware(['inner'])],
    })
    expect(process.listeners('SIGTERM').length).toBe(before + 1)
    await broker.start()
    await broker.stop()
    expect(process.listeners('SIGTERM').length).toBe(before)
  })
})
