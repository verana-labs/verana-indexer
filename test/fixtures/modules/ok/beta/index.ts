import { mod, noop } from '../../make'

export default mod('beta', {
  handlers: { 'beta/make_beta': noop },
  skips: ['bank/transfer'],
  seed: () => [],
  seedAfter: ['gamma'],
})
