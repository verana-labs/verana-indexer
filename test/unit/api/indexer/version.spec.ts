import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { readAppVersion, SPEC_VERSION } from '../../../../src/api/indexer/version.route'

const SEMVER =
  /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+[0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*)?$/

const withVersion = (version: unknown) => {
  const dir = mkdtempSync(path.join(tmpdir(), 'ver-'))
  writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version }))
  return dir
}

describe('Get Version values (L5110-5111)', () => {
  test('L5111 spec_version is 5.0.0-draft.N, N from the front matter "spec v5-draft2"', () => {
    expect(SPEC_VERSION).toBe('5.0.0-draft.2')
    expect(SPEC_VERSION).toMatch(SEMVER)
  })

  test('L5110 app_version is the package version, a 5.y.z SemVer', () => {
    const version = readAppVersion(withVersion('5.0.0-dev.0'))
    expect(version).toBe('5.0.0-dev.0')
    expect(version).toMatch(SEMVER)
  })

  test('a package version that is not a 5.y.z SemVer is refused', () => {
    expect(readAppVersion(withVersion('5.2.1'))).toBe('5.2.1')
    expect(readAppVersion(withVersion('5.0.0-rc.1'))).toBe('5.0.0-rc.1')
    for (const bad of ['3.1.0', '6.0.0', '5.0', 'v5.0.0', 5, null]) {
      expect(() => readAppVersion(withVersion(bad))).toThrow(/not a 5\.y\.z SemVer/)
    }
  })
})
