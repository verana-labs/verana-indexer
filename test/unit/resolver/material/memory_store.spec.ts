import { MemoryStore } from '../../../helper/resolver/memory_store'
import { storeContract } from '../../../helper/resolver/store_contract'

storeContract('memory', async () => ({ store: new MemoryStore(), close: async () => {} }))
