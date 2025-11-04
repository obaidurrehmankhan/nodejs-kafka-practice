import type { Config } from 'jest';

const config: Config = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  testMatch: ['**/?(*.)+(spec|test).ts'],
  globals: {
    'ts-jest': {
      tsconfig: './tsconfig.base.json'
    }
  },
  moduleNameMapper: {
    '^@node-kafka/common$': '<rootDir>/packages/common/src'
  }
};

export default config;
