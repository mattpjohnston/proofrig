import { createFileRoute } from "@tanstack/react-router";
import { handleStarterArchiveGet } from "../../lib/starter-proxy";
import { resolveGraderUrl } from "../../server/grade-submission";

export const Route = createFileRoute("/api/starter/$scenario")({
  server: {
    handlers: {
      GET: async ({ params }) => {
        return handleStarterArchiveGet(params.scenario, resolveGraderUrl());
      },
    },
  },
});
