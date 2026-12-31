import { mod, noop } from '../../make'

export default mod('two', { handlers: { 'x/dup': noop } })
