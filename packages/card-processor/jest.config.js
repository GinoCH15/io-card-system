/** @type {import('jest').Config} */
module.exports = {
  preset: "ts-jest",
  testEnvironment: "node",
  rootDir: "./src",
  testMatch: ["**/__tests__/**/*.test.ts"],
  moduleNameMapper: {
    "^@io/shared$": "<rootDir>/../../shared/src/index.ts",
    "^../../../../shared/src$": "<rootDir>/../../shared/src/index.ts",
    "^../../../../shared/src/(.*)$": "<rootDir>/../../shared/src/$1",
  },
  coverageDirectory: "../coverage",
  collectCoverageFrom: ["**/*.ts", "!**/__tests__/**", "!**/index.ts"],
};
