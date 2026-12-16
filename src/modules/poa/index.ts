import { defineModule } from '../../core/types'
import { m2Todo } from '../_m2_todo'
import { VALIDATOR } from './entities'
import { seedSeats } from './genesis'
import { POA_HANDLERS, POA_HOOKS } from './handlers'

// The poa module also owns the SDK events of the validators (`staking/*`, `slashing/slash`) and the hook of
// `MsgUnjail`; hold and release records are not events the spec lists
export default defineModule({
  name: 'poa',
  entities: [VALIDATOR],
  handlers: POA_HANDLERS,
  msgHooks: POA_HOOKS,
  skips: ['poa/hold_validator_record', 'poa/release_validator_record', ...m2Todo('poa')],
  seed: seedSeats,
  seedAfter: ['group'],
  ticks: [],
})
