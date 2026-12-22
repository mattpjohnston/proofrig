import { defineConfig } from "@playwright/test";

const url = "http://localhost:4296";

export default defineConfig({
  testDir: "./test/e2e",
  workers: 1,
  use: { baseURL: url },
  webServer: { command: "pnpm exec vite preview --port 4296 --strictPort --bypass-lock", url },
});
