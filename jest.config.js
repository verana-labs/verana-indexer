const project = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  transform: {
    '^.+\\.(ts|js)$': [
      'ts-jest',
      {
        tsconfig: 'tsconfig.json',
        isolatedModules: true,
        useESM: true,
      },
    ],
  },
  // ES-module-only packages
  transformIgnorePatterns: ['/node_modules/(?!(\\.pnpm/)?(@noble|canonicalize))'],
  extensionsToTreatAsEsm: ['.ts'],
  moduleNameMapper: {
    '^(\\.{1,2}/.*)\\.js$': '$1',
  },
  globals: {
    'ts-jest': {
      isolatedModules: true,
    },
  },
}

const heavy = { ...project, setupFilesAfterEnv: ['<rootDir>/test/config/heavy_timeout.ts'] }

export default {
  maxWorkers: 1,
  projects: [
    { ...project, displayName: 'unit', testMatch: ['<rootDir>/test/unit/**/*.spec.ts'] },
    {
      ...heavy,
      displayName: 'db',
      testMatch: ['<rootDir>/test/db/**/*.spec.ts'],
      globalSetup: '<rootDir>/test/config/global_setup.ts',
      globalTeardown: '<rootDir>/test/config/global_teardown.ts',
    },
    {
      ...heavy,
      displayName: 'spec',
      testMatch: ['<rootDir>/test/spec/**/*.spec.ts'],
      globalSetup: '<rootDir>/test/config/global_setup.ts',
      globalTeardown: '<rootDir>/test/config/global_teardown.ts',
    },
    { ...heavy, displayName: 'replay', testMatch: ['<rootDir>/test/replay/**/*.spec.ts'] },
  ],
}
