import type { CloudflareConfig } from "cf/config";

export default {
  worker: {
    name: "proofrig-web-local",
    compatibilityDate: "2026-12-16",
    compatibilityFlags: ["nodejs_compat"],
    entrypoint: "@tanstack/react-start/server-entry",
    observability: {
      enabled: false,
    },
  },
} satisfies CloudflareConfig;
