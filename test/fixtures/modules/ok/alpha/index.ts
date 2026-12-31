import { entity, mod, noop } from '../../make'

export default mod('alpha', {
  entities: [entity('ALPHA', 'alpha_item')],
  handlers: { 'alpha/make_alpha': noop },
  seed: () => [],
})
