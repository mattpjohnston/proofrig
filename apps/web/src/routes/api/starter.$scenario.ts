import { createFileRoute } from "@tanstack/react-router";
import { handleStarterArchiveGet } from "../../lib/starter-proxy";
import { normalizeGraderScenarioSlug } from "../../lib/submission";
import { resolveGraderUrl } from "../../server/grade-submission";

export const Route = createFileRoute("/api/starter/$scenario")({
  server: {
    handlers: {
      GET: async ({ params }) => {
        const normalized = normalizeGraderScenarioSlug(params.scenario) ?? params.scenario;
        return handleStarterArchiveGet(normalized, resolveGraderUrl());
      },
    },
  },
});
