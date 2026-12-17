import { mod, noop } from '../../make'

export default mod('one', { handlers: { 'x/dup': noop } })
