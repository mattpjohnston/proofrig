import { defineConfig } from "oxlint";

// Generic starter. Add repo-specific restricted-syntax guards in the product repo.
export default defineConfig({
  ignorePatterns: [
    "dist/**",
    "node_modules/**",
    "artifacts/**",
    ".wrangler/**",
    ".cursor/**",
    ".agents/**",
  ],
  categories: {
    correctness: "error",
    suspicious: "error",
  },
  options: {
    typeAware: true,
    denyWarnings: true,
  },
  env: {
    builtin: true,
  },
  rules: {
    "typescript/no-explicit-any": "error",
    "typescript/no-non-null-assertion": "error",
    "typescript/no-misused-promises": "error",
    "typescript/switch-exhaustiveness-check": "error",
    "typescript/no-unused-vars": ["error", { argsIgnorePattern: "^_", varsIgnorePattern: "^_" }],
  },
});
