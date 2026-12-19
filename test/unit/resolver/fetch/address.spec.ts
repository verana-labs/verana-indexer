import { describe, expect, test } from '@jest/globals'
import {
  embeddedV4,
  IPV4_REFUSED,
  IPV6_REFUSED,
  isRefusedAddress,
  parseIPv6,
} from '../../../../src/resolver/fetch/address'

// One sample inside every registry range, derived by hand (not from the table under test).
const V4_SAMPLES: Record<string, string> = {
  '0.0.0.0/8': '0.1.2.3',
  '10.0.0.0/8': '10.255.255.254',
  '100.64.0.0/10': '100.127.255.255',
  '127.0.0.0/8': '127.0.0.1',
  '169.254.0.0/16': '169.254.169.254',
  '172.16.0.0/12': '172.31.0.1',
  '192.0.0.0/24': '192.0.0.100',
  '192.0.0.0/29': '192.0.0.3',
  '192.0.0.8/32': '192.0.0.8',
  '192.0.0.9/32': '192.0.0.9',
  '192.0.0.10/32': '192.0.0.10',
  '192.0.0.170/32': '192.0.0.170',
  '192.0.0.171/32': '192.0.0.171',
  '192.0.2.0/24': '192.0.2.77',
  '192.31.196.0/24': '192.31.196.1',
  '192.52.193.0/24': '192.52.193.1',
  '192.88.99.0/24': '192.88.99.1',
  '192.168.0.0/16': '192.168.1.1',
  '192.175.48.0/24': '192.175.48.1',
  '198.18.0.0/15': '198.19.255.255',
  '198.51.100.0/24': '198.51.100.1',
  '203.0.113.0/24': '203.0.113.9',
  '224.0.0.0/4': '239.255.255.250',
  '240.0.0.0/4': '250.1.1.1',
  '255.255.255.255/32': '255.255.255.255',
}

const V6_SAMPLES: Record<string, string> = {
  '::/96': '::',
  '::1/128': '::1',
  '::ffff:0:0/96': '::ffff:8.8.8.8',
  '64:ff9b::/96': '64:ff9b::808:808',
  '64:ff9b:1::/48': '64:ff9b:1:0:0:0:0:1',
  '100::/64': '100::1',
  '100:0:0:1::/64': '100:0:0:1::5',
  '2001::/23': '2001:1ff::1',
  '2001::/32': '2001:0:4136:e378:8000:63bf:3fff:fdd2',
  '2001:1::1/128': '2001:1::1',
  '2001:1::2/128': '2001:1::2',
  '2001:1::3/128': '2001:1::3',
  '2001:2::/48': '2001:2:0:ff::1',
  '2001:3::/32': '2001:3::1',
  '2001:4:112::/48': '2001:4:112::35',
  '2001:10::/28': '2001:1f::1',
  '2001:20::/28': '2001:2f::1',
  '2001:30::/28': '2001:3f::1',
  '2001:db8::/32': '2001:db8:abcd::1',
  '2002::/16': '2002:c000:204::1',
  '2620:4f:8000::/48': '2620:4f:8000::1',
  '3fff::/20': '3fff:fff::1',
  '5f00::/16': '5f00::1',
  'fc00::/7': 'fd12:3456::1',
  'fe80::/10': 'fe80::1',
  'fec0::/10': 'fec0::1',
  'ff00::/8': 'ff02::1',
}

const PUBLIC = [
  '8.8.8.8',
  '1.1.1.1',
  '93.184.216.34',
  '172.32.0.1',
  '100.128.0.1',
  '192.0.3.1',
  '198.20.0.1',
  '223.255.255.255',
]
const PUBLIC_V6 = ['2606:4700:4700::1111', '2a00:1450:4001::200e', '2001:4860:4860::8888', '2001:200::1', '2400::1']

describe('refused ranges', () => {
  test('a sample for every IPv4 range is refused', () => {
    expect(Object.keys(V4_SAMPLES).sort()).toEqual(IPV4_REFUSED.map(([c]) => c).sort())
    for (const [range, sample] of Object.entries(V4_SAMPLES))
      expect([range, isRefusedAddress(sample)]).toEqual([range, true])
  })

  test('a sample for every IPv6 range is refused', () => {
    expect(Object.keys(V6_SAMPLES).sort()).toEqual(IPV6_REFUSED.map(([c]) => c).sort())
    for (const [range, sample] of Object.entries(V6_SAMPLES))
      expect([range, isRefusedAddress(sample)]).toEqual([range, true])
  })

  test('range edges', () => {
    expect(isRefusedAddress('172.15.255.255')).toBe(false)
    expect(isRefusedAddress('172.16.0.0')).toBe(true)
    expect(isRefusedAddress('172.31.255.255')).toBe(true)
    expect(isRefusedAddress('172.32.0.0')).toBe(false)
    expect(isRefusedAddress('100.63.255.255')).toBe(false)
    expect(isRefusedAddress('100.64.0.0')).toBe(true)
    expect(isRefusedAddress('198.17.255.255')).toBe(false)
    expect(isRefusedAddress('198.18.0.0')).toBe(true)
    expect(isRefusedAddress('223.255.255.255')).toBe(false)
    expect(isRefusedAddress('224.0.0.0')).toBe(true)
    expect(isRefusedAddress('2001:200::1')).toBe(false)
    expect(isRefusedAddress('fbff::1')).toBe(false)
    expect(isRefusedAddress('fe7f::1')).toBe(false)
  })

  test('public addresses are allowed', () => {
    for (const a of [...PUBLIC, ...PUBLIC_V6]) expect([a, isRefusedAddress(a)]).toEqual([a, false])
  })

  test('IPv4-mapped and IPv4-compatible IPv6', () => {
    expect(isRefusedAddress('::ffff:127.0.0.1')).toBe(true)
    expect(isRefusedAddress('::ffff:7f00:1')).toBe(true)
    expect(isRefusedAddress('::ffff:10.1.2.3')).toBe(true)
    expect(isRefusedAddress('::127.0.0.1')).toBe(true)
    expect(isRefusedAddress('::7f00:1')).toBe(true)
    expect(isRefusedAddress('::a00:1')).toBe(true)
    expect(isRefusedAddress('0:0:0:0:0:0:808:808')).toBe(true)
  })

  test('NAT64 is refused whole, whatever the embedded IPv4', () => {
    expect(isRefusedAddress('64:ff9b::7f00:1')).toBe(true)
    expect(isRefusedAddress('64:ff9b::127.0.0.1')).toBe(true)
    expect(isRefusedAddress('64:ff9b::a9fe:a9fe')).toBe(true)
    expect(isRefusedAddress('64:ff9b::c0a8:101')).toBe(true)
    expect(isRefusedAddress('64:ff9b::808:808')).toBe(true)
    expect(isRefusedAddress('64:ff9b::1:2')).toBe(true)
  })

  test('6to4 and Teredo embed a refused IPv4', () => {
    expect(isRefusedAddress('2002:7f00:1::1')).toBe(true)
    expect(isRefusedAddress('2002:a00:1::')).toBe(true)
    expect(isRefusedAddress('2002:c0a8:101::1')).toBe(true)
    expect(isRefusedAddress('2002:0808:0808::1')).toBe(true)
    const teredo = parseIPv6('2001:0:4136:e378:8000:63bf:80ff:fffe')
    expect(teredo && embeddedV4(teredo).map((b) => [...b].join('.'))).toEqual(['65.54.227.120', '127.0.0.1'])
    expect(isRefusedAddress('2001:0:4136:e378:8000:63bf:80ff:fffe')).toBe(true)
  })

  test('embedded extraction for each form', () => {
    const dotted = (a: string) => embeddedV4(parseIPv6(a) as Uint8Array).map((b) => [...b].join('.'))
    expect(dotted('::ffff:1.2.3.4')).toEqual(['1.2.3.4'])
    expect(dotted('::1.2.3.4')).toEqual(['1.2.3.4'])
    expect(dotted('64:ff9b::1.2.3.4')).toEqual(['1.2.3.4'])
    expect(dotted('2002:102:304::')).toEqual(['1.2.3.4'])
    expect(dotted('2606:4700::1')).toEqual([])
  })

  test('unparseable input is refused', () => {
    for (const a of ['', 'x', '1.2.3', '1.2.3.4.5', '::g', '1:2:3:4:5:6:7:8:9', '999.1.1.1'])
      expect(isRefusedAddress(a)).toBe(true)
  })
})
