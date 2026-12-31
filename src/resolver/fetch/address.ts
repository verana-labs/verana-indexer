import { isIP } from 'node:net'

type Range = readonly [cidr: string, name: string]

// IANA IPv4 Special-Purpose Address Registry, plus multicast and the 240/4 reserved block.
export const IPV4_REFUSED: readonly Range[] = [
  ['0.0.0.0/8', 'This network'],
  ['10.0.0.0/8', 'Private-Use'],
  ['100.64.0.0/10', 'Shared Address Space'],
  ['127.0.0.0/8', 'Loopback'],
  ['169.254.0.0/16', 'Link Local'],
  ['172.16.0.0/12', 'Private-Use'],
  ['192.0.0.0/24', 'IETF Protocol Assignments'],
  ['192.0.0.0/29', 'DS-Lite'],
  ['192.0.0.8/32', 'IPv4 dummy address'],
  ['192.0.0.9/32', 'PCP Anycast'],
  ['192.0.0.10/32', 'TURN Anycast'],
  ['192.0.0.170/32', 'NAT64/DNS64 Discovery'],
  ['192.0.0.171/32', 'NAT64/DNS64 Discovery'],
  ['192.0.2.0/24', 'Documentation (TEST-NET-1)'],
  ['192.31.196.0/24', 'AS112-v4'],
  ['192.52.193.0/24', 'AMT'],
  ['192.88.99.0/24', 'Deprecated 6to4 Relay Anycast'],
  ['192.168.0.0/16', 'Private-Use'],
  ['192.175.48.0/24', 'Direct Delegation AS112 Service'],
  ['198.18.0.0/15', 'Benchmarking'],
  ['198.51.100.0/24', 'Documentation (TEST-NET-2)'],
  ['203.0.113.0/24', 'Documentation (TEST-NET-3)'],
  ['224.0.0.0/4', 'Multicast'],
  ['240.0.0.0/4', 'Reserved'],
  ['255.255.255.255/32', 'Limited Broadcast'],
]

// IANA IPv6 Special-Purpose Address Registry, plus multicast, IPv4-compatible and site-local.
export const IPV6_REFUSED: readonly Range[] = [
  ['::/96', 'Unspecified, IPv4-compatible'],
  ['::1/128', 'Loopback'],
  ['::ffff:0:0/96', 'IPv4-mapped'],
  ['64:ff9b::/96', 'NAT64'],
  ['64:ff9b:1::/48', 'Local-Use IPv4/IPv6 Translation'],
  ['100::/64', 'Discard-Only'],
  ['100:0:0:1::/64', 'Dummy IPv6 Prefix'],
  ['2001::/23', 'IETF Protocol Assignments'],
  ['2001::/32', 'Teredo'],
  ['2001:1::1/128', 'PCP Anycast'],
  ['2001:1::2/128', 'TURN Anycast'],
  ['2001:1::3/128', 'DNS-SD SRP Anycast'],
  ['2001:2::/48', 'Benchmarking'],
  ['2001:3::/32', 'AMT'],
  ['2001:4:112::/48', 'AS112-v6'],
  ['2001:10::/28', 'ORCHID'],
  ['2001:20::/28', 'ORCHIDv2'],
  ['2001:30::/28', 'Drone Remote ID'],
  ['2001:db8::/32', 'Documentation'],
  ['2002::/16', '6to4'],
  ['2620:4f:8000::/48', 'Direct Delegation AS112 Service'],
  ['3fff::/20', 'Documentation'],
  ['5f00::/16', 'SRv6 SIDs'],
  ['fc00::/7', 'Unique-Local'],
  ['fe80::/10', 'Link-Local Unicast'],
  ['fec0::/10', 'Site-Local (deprecated)'],
  ['ff00::/8', 'Multicast'],
]

const NAT64 = '64:ff9b::/96'

export function parseIPv4(text: string): Uint8Array | null {
  if (isIP(text) !== 4) return null
  return Uint8Array.from(text.split('.').map(Number))
}

export function parseIPv6(text: string): Uint8Array | null {
  const bare = text.replace(/^\[|\]$/g, '')
  if (isIP(bare) !== 6) return null
  let s = bare
  const v4 = /(\d+\.\d+\.\d+\.\d+)$/.exec(s)
  if (v4) {
    const o = v4[1].split('.').map(Number)
    s = `${s.slice(0, s.length - v4[1].length)}${((o[0] << 8) | o[1]).toString(16)}:${((o[2] << 8) | o[3]).toString(16)}`
  }
  const halves = s.split('::')
  const head = halves[0] ? halves[0].split(':') : []
  const tail = halves.length > 1 && halves[1] ? halves[1].split(':') : []
  const fill = halves.length > 1 ? 8 - head.length - tail.length : 0
  const groups = [...head, ...new Array<string>(fill).fill('0'), ...tail].map((g) => Number.parseInt(g, 16))
  const out = new Uint8Array(16)
  groups.forEach((g, i) => {
    out[i * 2] = g >> 8
    out[i * 2 + 1] = g & 0xff
  })
  return out
}

function inRange(bytes: Uint8Array, cidr: string): boolean {
  const [base, len] = cidr.split('/')
  const prefix = Number(len)
  const b = bytes.length === 4 ? parseIPv4(base) : parseIPv6(base)
  if (!b || b.length !== bytes.length) return false
  const full = prefix >> 3
  for (let i = 0; i < full; i++) if (bytes[i] !== b[i]) return false
  const rem = prefix & 7
  if (rem === 0) return true
  const mask = (0xff << (8 - rem)) & 0xff
  return (bytes[full] & mask) === (b[full] & mask)
}

function refusedV4(bytes: Uint8Array): boolean {
  return IPV4_REFUSED.some(([cidr]) => inRange(bytes, cidr))
}

// IPv4 addresses embedded in an IPv6 address: IPv4-mapped/-compatible, NAT64, 6to4, Teredo.
export function embeddedV4(bytes: Uint8Array): Uint8Array[] {
  const out: Uint8Array[] = []
  if (inRange(bytes, '::/96') || inRange(bytes, '::ffff:0:0/96') || inRange(bytes, NAT64)) out.push(bytes.slice(12, 16))
  if (inRange(bytes, '2002::/16')) out.push(bytes.slice(2, 6))
  if (inRange(bytes, '2001::/32')) {
    out.push(bytes.slice(4, 8))
    out.push(Uint8Array.from(bytes.slice(12, 16), (x) => x ^ 0xff))
  }
  return out
}

export function isRefusedAddress(address: string): boolean {
  const v4 = parseIPv4(address)
  if (v4) return refusedV4(v4)
  const v6 = parseIPv6(address)
  if (!v6) return true
  if (IPV6_REFUSED.some(([cidr]) => inRange(v6, cidr))) return true
  return embeddedV4(v6).some(refusedV4)
}
