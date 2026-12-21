import { defineConfig } from "oxlint";

export default defineConfig({
  ignorePatterns: [
    "dist/**",
    "node_modules/**",
    ".wrangler/**",
    ".cloudflare/**",
    "src/routeTree.gen.ts",
    "worker-configuration.d.ts",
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
    browser: true,
  },
  rules: {
    "typescript/no-explicit-any": "error",
    "typescript/no-non-null-assertion": "error",
    "typescript/no-misused-promises": "error",
    "typescript/switch-exhaustiveness-check": "error",
    "typescript/no-unused-vars": ["error", { argsIgnorePattern: "^_", varsIgnorePattern: "^_" }],
  },
});
