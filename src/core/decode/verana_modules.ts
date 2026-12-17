import * as ac from '../../gen/verana/ac/v1/tx'
import * as co from '../../gen/verana/co/v1/tx'
import * as cs from '../../gen/verana/cs/v1/tx'
import * as de from '../../gen/verana/de/v1/tx'
import * as di from '../../gen/verana/di/v1/tx'
import * as ds from '../../gen/verana/ds/v1/tx'
import * as ec from '../../gen/verana/ec/v1/tx'
import * as gf from '../../gen/verana/gf/v1/tx'
import * as poa from '../../gen/verana/poa/v1/tx'
import * as td from '../../gen/verana/td/v1/tx'
import * as vs from '../../gen/verana/vs/v1/tx'
import * as xr from '../../gen/verana/xr/v1/tx'

export type Module = Record<string, unknown>

export const VERANA_TX_MODULES: Module[] = [ac, co, cs, de, di, ds, ec, gf, poa, td, vs, xr]

// a request message: named Msg*, not a Response, not the service client
export const isRequestName = (name: string) =>
  /^Msg[A-Za-z0-9]+$/.test(name) && !name.endsWith('Response') && name !== 'MsgClientImpl'

export interface MsgCodec {
  decode(input: Uint8Array): unknown
  toJSON(message: never): unknown
}

export const isCodec = (v: unknown): v is MsgCodec =>
  typeof v === 'object' &&
  v !== null &&
  typeof (v as MsgCodec).decode === 'function' &&
  typeof (v as MsgCodec).toJSON === 'function'

// type URL -> codec of every Verana request message
export function veranaCodecs(): Map<string, MsgCodec> {
  const map = new Map<string, MsgCodec>()
  for (const mod of VERANA_TX_MODULES) {
    const pkg = mod.protobufPackage as string
    for (const [name, value] of Object.entries(mod)) {
      if (isRequestName(name) && isCodec(value)) map.set(`/${pkg}.${name}`, value)
    }
  }
  return map
}
