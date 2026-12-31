import { MsgType } from '../../gen/verana/de/v1/msg_type'
import { veranaCodecs } from '../decode/verana_modules'

const PREFIX = 'MSG_TYPE_'

const pascal = (upperSnake: string): string =>
  upperSnake
    .toLowerCase()
    .split('_')
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join('')

// type URL -> MSG_TYPE_ name, for every MsgType value that names a message
export function buildMsgTypeMap(): Map<string, string> {
  // short name -> type URL; a name shared by several modules is ambiguous and names nothing
  const urls: Record<string, string | null> = {}
  for (const url of veranaCodecs().keys()) {
    const short = shortMsgName(url)
    urls[short] = short in urls ? null : url
  }
  const map = new Map<string, string>()
  for (const name of Object.keys(MsgType)) {
    if (!name.startsWith(PREFIX) || name === 'MSG_TYPE_UNSPECIFIED') continue
    const url = urls[`Msg${pascal(name.slice(PREFIX.length))}`]
    if (!url) throw new Error(`${name} names no message type URL`)
    const other = map.get(url)
    if (other) throw new Error(`${other} and ${name} name the same type URL ${url}`)
    map.set(url, name)
  }
  return map
}

let cached: Map<string, string> | null = null

// null when the message has no MsgType value
export function msgTypeOf(typeUrl: string): string | null {
  cached ??= buildMsgTypeMap()
  return cached.get(typeUrl) ?? null
}

// `/verana.ac.v1.MsgStartOnboarding` -> `MsgStartOnboarding`
export const shortMsgName = (typeUrl: string): string => typeUrl.slice(typeUrl.lastIndexOf('.') + 1)
