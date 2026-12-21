import { createServerFn } from "@tanstack/react-start";
import {
  DEFAULT_GRADER_URL,
  SubmissionInputSchema,
  fetchGraderHealth,
  submitToGraderApi,
  type ContainerGradeResponse,
  type GraderHealthResult,
} from "../lib/submission";

export type GraderHealthSnapshot = GraderHealthResult & {
  readonly graderOrigin: string;
};

interface MaybeProcessGlobal {
  readonly process?: {
    readonly env?: Readonly<Record<string, string | undefined>>;
  };
}

export function resolveGraderUrl(): string {
  const envValue = (globalThis as MaybeProcessGlobal).process?.env?.["PROOFRIG_GRADER_URL"];
  const trimmed = envValue?.trim();
  const base = trimmed !== undefined && trimmed.length > 0 ? trimmed : DEFAULT_GRADER_URL;
  return base.replace(/\/+$/, "");
}

export const checkGraderHealthFn = createServerFn({ method: "GET" }).handler(
  async (): Promise<GraderHealthSnapshot> => {
    const graderOrigin = resolveGraderUrl();
    const health = await fetchGraderHealth(graderOrigin);
    return { ...health, graderOrigin };
  },
);

export const gradeSubmissionFn = createServerFn({ method: "POST" })
  .validator(SubmissionInputSchema)
  .handler(async ({ data }): Promise<ContainerGradeResponse> => {
    return submitToGraderApi(resolveGraderUrl(), data);
  });
