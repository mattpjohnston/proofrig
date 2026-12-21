import { createServerFn } from "@tanstack/react-start";
import { evaluateLocalPreviewSubmission, SubmissionInputSchema, type SubmissionPreviewResult } from "../lib/submission";

export const gradeSubmissionFn = createServerFn({ method: "POST" })
  .validator(SubmissionInputSchema)
  .handler(({ data }): SubmissionPreviewResult => {
    return evaluateLocalPreviewSubmission(data);
  });
