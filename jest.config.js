const project = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  transform: {
    '^.+\\.ts$': [
      'ts-jest',
      {
        tsconfig: 'tsconfig.json',
        isolatedModules: true,
        useESM: true,
      },
    ],
  },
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

export default {
  maxWorkers: 1,
  projects: [
    { ...project, displayName: 'unit', testMatch: ['<rootDir>/test/unit/**/*.spec.ts'] },
    {
      ...project,
      displayName: 'db',
      testMatch: ['<rootDir>/test/db/**/*.spec.ts'],
      globalSetup: '<rootDir>/test/config/global_setup.ts',
      globalTeardown: '<rootDir>/test/config/global_teardown.ts',
    },
    {
      ...project,
      displayName: 'spec',
      testMatch: ['<rootDir>/test/spec/**/*.spec.ts'],
      globalSetup: '<rootDir>/test/config/global_setup.ts',
      globalTeardown: '<rootDir>/test/config/global_teardown.ts',
    },
    { ...project, displayName: 'replay', testMatch: ['<rootDir>/test/replay/**/*.spec.ts'] },
  ],
}
