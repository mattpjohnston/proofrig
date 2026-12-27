import { createServer } from "node:http";
import process from "node:process";
import { expect, test } from "@playwright/test";
import { graderPort } from "../../playwright.config";
import type { ContainerGradeResponse } from "../../src/lib/submission";

const cases = [
  {
    id: "PR-01",
    action: "Investigate the retry",
    exhibit: "$99.98",
    trace: "amount_cents=4999",
    plans: ["Check each receipt", "Trace payments across restarts", "Budget for two timeouts"],
    miss: 0,
    pass: 1,
    other: 2,
    missed: "unfinished payments",
    caught: 7,
    otherResult: "203.8 ms",
    otherCaught: 8,
    accepted: 1,
    total: 8,
  },
  {
    id: "PR-02",
    action: "Investigate the wait",
    exhibit: "575.75 ms",
    trace: "first_token_ms=579.75",
    plans: ["Follow the whole reply", "Measure burst capacity", "Check peak memory"],
    miss: 2,
    pass: 0,
    other: 1,
    missed: "64 memory blocks",
    caught: 9,
    otherResult: "22 ms",
    otherCaught: 10,
    accepted: 2,
    total: 11,
  },
  {
    id: "PR-03",
    action: "Investigate the copies",
    exhibit: "6 / 8",
    trace: "corrupted_chunks=[5]",
    plans: ["Audit finished files", "Halve the copy deadline", "Track each healthy machine"],
    miss: 0,
    pass: 2,
    other: 1,
    missed: "seven healthy machines",
    caught: 7,
    otherResult: "2650 ms",
    otherCaught: 8,
    accepted: 0,
    total: 8,
  },
];

for (const item of cases) {
  test(`${item.id} follows the evidence, corrects a missed failure and reopens the verdict`, async ({ page }) => {
    const errors: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto(`/?scenario=${item.id}&view=arena`);
    await expect(page.getByRole("heading", { level: 1 })).toHaveText("Would you ship this patch?");
    await expect(page.getByRole("figure")).toContainText(item.exhibit);
    await expect(page.getByRole("checkbox")).toHaveCount(0);
    await page.getByRole("link", { name: item.action }).press("Enter");
    await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(page.getByRole("button", { name: "Flag line" })).toBeFocused();
    await page.keyboard.press("Tab");
    await page.keyboard.press("Enter");
    await expect(page.getByText(item.trace, { exact: false }).first()).toBeVisible();
    await page.getByRole("link", { name: "Choose a test plan" }).click();
    const replay = page.getByRole("button", { name: "Run recorded replay" });
    const plans = page.getByRole("radio");
    await expect(plans).toHaveCount(3);
    await expect(page.getByRole("radio", { checked: true })).toHaveCount(0);
    await expect(page.getByRole("checkbox")).toHaveCount(0);
    await expect(replay).toBeDisabled();
    for (const [index, name] of item.plans.entries()) {
      await expect(plans.nth(index)).toHaveAccessibleName(new RegExp(name));
    }
    await plans.nth(item.miss).press("Space");
    await expect(plans.nth(item.miss)).toBeChecked();
    await replay.click();
    await expect(page.getByRole("heading", { name: "What got through" })).toBeVisible();
    await expect(page.locator(".missed")).toContainText(item.missed);
    await expect(page.getByText(`${item.caught} / ${item.total}`, { exact: true })).toBeVisible();
    await expect(page.getByText("2 / 2", { exact: true })).toBeVisible();
    await page.getByRole("link", { name: "Try again" }).click();
    await expect(plans.nth(item.miss)).toBeChecked();
    await plans.nth(item.other).check();
    await replay.click();
    await expect(page.getByText(item.otherResult, { exact: false }).first()).toBeVisible();
    await expect(page.getByText(`${item.otherCaught} / ${item.total}`, { exact: true })).toBeVisible();
    await expect(page.getByText(`${item.accepted} / 2`, { exact: true })).toBeVisible();
    await page.goBack();
    await expect(plans.nth(item.other)).toBeChecked();
    await plans.nth(item.pass).check();
    await page.reload();
    await expect(plans.nth(item.pass)).toBeChecked();
    await replay.click();
    await expect(page.getByText("Review complete", { exact: false })).toBeVisible();
    await page.reload();
    await expect(page.getByText(`${item.total} / ${item.total}`, { exact: true })).toBeVisible();
    await expect(page.getByText("2 / 2", { exact: true })).toBeVisible();
    await page.getByText("All recorded results").click();
    await expect(page.getByRole("table")).toContainText("M0_buggy_ai_pr");
    await page.getByRole("link", { name: "Try your own code" }).click();
    await expect(page.getByLabel("Python checks (spec.py)")).toHaveValue(new RegExp(item.id));
    await page.getByRole("link", { name: /Back to the review/ }).click();
    await expect(page.getByText("Review complete", { exact: false })).toBeVisible();
    await page.getByRole("link", { name: "Edit test plan" }).click();
    await expect(plans.nth(item.pass)).toBeChecked();
    await page.getByRole("link", { name: "Evidence" }).click();
    await page.getByRole("link", { name: "Choose a test plan" }).click();
    await expect(plans.nth(item.pass)).toBeChecked();
    expect(errors).toEqual([]);
  });
}

test("a custom plan can start from scratch, survive reload and return to a named plan", async ({ page }) => {
  await page.goto("/?scenario=PR-02&step=checks");
  const customise = page.getByText("Customise checks and time limit", { exact: false });
  await customise.press("Enter");
  await expect(page.getByRole("checkbox", { checked: true })).toHaveCount(0);
  await expect(page.getByRole("button", { name: /Select all/ })).toHaveCount(0);
  await page.getByRole("checkbox", { name: /Free all memory/ }).check();
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.getByText("Custom plan · No time limit")).toBeVisible();
  await page.reload();
  await page.getByRole("link", { name: "Test plan" }).click();
  await customise.press("Space");
  await expect(page.getByRole("checkbox", { checked: true })).toHaveCount(1);
  await page.getByRole("radio", { name: /Measure burst/ }).check();
  await expect(page.getByRole("slider", { name: /first token/ })).toHaveValue("25");
  await expect(page.getByRole("checkbox", { checked: true })).toHaveCount(6);
  await page.getByText("Exact rules").click();
  await expect(page.getByText("short_prompt_ttft_p99_ms <= threshold")).toBeVisible();
});

test("a tight time limit blocks a safe fix, and each case keeps its own choices", async ({ page }) => {
  await page.goto("/?scenario=PR-01&step=checks");
  const plan = page.getByRole("radio", { name: /Check each receipt/ });
  await plan.press("Space");
  await plan.press("ArrowDown");
  await expect(page.getByRole("radio", { name: /Trace payments/ })).toBeChecked();
  await page.getByText("Customise checks and time limit", { exact: false }).click();
  const repeat = page.getByRole("checkbox", { name: /Repeat/ });
  await expect(repeat).toBeChecked();
  await repeat.press("Space");
  await expect(repeat).not.toBeChecked();
  await expect(page.getByRole("radio", { checked: true })).toHaveCount(0);
  await page.getByRole("slider", { name: /latency/ }).press("Home");
  await expect(page).toHaveURL(/limit=150/);
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.getByRole("heading", { name: "Safe fixes you blocked" })).toBeVisible();
  await expect(page.getByText(/203.8 ms/).first()).toBeVisible();
  await expect(page.getByText("8 / 8", { exact: true })).toBeVisible();
  await page.getByText("All recorded results").click();
  await expect(
    page.getByRole("row").filter({ hasText: "M5_ram_recon_lost_on_crash" }).filter({ hasText: "crash_restart" }),
  ).toContainText("skipped");
  await page.getByRole("link", { name: "Try again" }).click();
  await page.getByText("Customise checks and time limit", { exact: false }).click();
  await expect(repeat).not.toBeChecked();
  const limit = page.getByRole("slider", { name: /latency/ });
  await expect(limit).toHaveValue("150");
  await limit.press("ArrowRight");
  await limit.press("ArrowRight");
  await expect(limit).toHaveValue("250");
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.locator(".missed")).toContainText("unfinished payments");
  await expect(page.getByText("2 / 2", { exact: true })).toBeVisible();
  const switcher = page.getByRole("combobox");
  await switcher.selectOption("PR-03");
  await expect(page.getByRole("figure")).toContainText("File audit");
  await switcher.selectOption("PR-01");
  await expect(page.getByText("Custom plan · 250 ms")).toBeVisible();
  await expect(page.locator(".missed")).toContainText("unfinished payments");
  await page.goBack();
  await expect(page.getByRole("figure")).toContainText("File audit");
});

test("code stays in the tab when switching cases and validation preserves edits", async ({ page }) => {
  await page.goto("/?scenario=PR-01&view=byop");
  const code = page.getByLabel("Python checks (spec.py)");
  const submit = page.getByRole("button", { name: "Run local grader" });
  await expect(submit).toBeEnabled();
  await code.fill("draft");
  await submit.click();
  await expect(code).toBeFocused();
  await expect(code).toHaveValue("draft");
  await page.getByRole("combobox").selectOption("PR-02");
  await expect(code).toHaveValue(/PR-02/);
  await page.getByRole("combobox").selectOption("PR-01");
  await expect(code).toHaveValue("draft");
  await page.getByRole("radio", { name: /Service fix/ }).check();
  const fix = page.getByLabel("Python service fix (checkout.py)");
  await expect(fix).toHaveValue("");
  await fix.fill("edited service");
  await page.getByRole("radio", { name: /Checks/ }).check();
  await expect(code).toHaveValue("draft");
  await page.getByRole("radio", { name: /Service fix/ }).check();
  await expect(fix).toHaveValue("edited service");
  await expect(page).not.toHaveURL(/draft|edited/);
});

test("phone review keeps evidence and keyboard controls usable through replay", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.emulateMedia({ colorScheme: "dark", reducedMotion: "reduce" });
  await page.goto("/");
  const start = page.getByRole("link", { name: "Investigate the retry" });
  await expect(start).toBeInViewport();
  await start.click();

  await page.getByText("Inspect the patch", { exact: false }).first().click();
  const line = page.getByRole("button", { name: /Added line/ }).first();
  await line.press("Enter");
  await expect(line).toHaveAttribute("aria-pressed", "true");
  await page.getByText("Recorded probes and traces", { exact: true }).first().click();
  await page.getByRole("tab", { name: "sqlite_pool_stats" }).press("ArrowRight");
  await expect(page.getByRole("tab", { name: "stripe ledger" })).toHaveAttribute("aria-selected", "true");
  await page.getByText("Explore the timing chart").click();
  const scrub = page.getByRole("slider", { name: /Scrub cursor/ });
  await scrub.press("Home");
  await expect(scrub).toHaveValue("0");
  await page.getByRole("link", { name: "Choose a test plan" }).click();
  await page.getByRole("radio", { name: /Check each receipt/ }).check();
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.getByText("1 flagged", { exact: true }).first()).toBeVisible();
  await expect(page.getByRole("heading", { name: "What got through" })).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(360);
});

test("PR-01 shows capture before timeout and identifies the delayed response", async ({ page }) => {
  await page.goto("/");
  const events = page.getByRole("figure").getByRole("listitem");
  await expect(events).toHaveText([
    /First charge.*Response delayed 160 ms.*\$49\.99/,
    /Request timed out.*100 ms/,
    /Retry charged again.*\$49\.99/,
  ]);
  await page.getByRole("link", { name: "Investigate the retry" }).click();
  await expect(page.getByText(/Stripe captured the first charge, then delayed its response by 160 ms/)).toBeVisible();
  await page.getByText("Recorded probes and traces", { exact: true }).first().click();
  await page.getByRole("button", { name: /Stripe read timeout/ }).click();
  await expect(page.getByRole("tabpanel")).toContainText("Stripe had already captured the payment");
  await page.getByRole("tab", { name: "stripe ledger" }).click();
  await page.getByRole("button", { name: /2 captured charges/ }).click();
  await expect(page.getByRole("tabpanel")).toContainText("before the 100 ms timeout");
  await page.getByText("Explore the timing chart").click();
  const cursor = page.getByRole("slider", { name: /Scrub cursor/ });
  await cursor.press("Home");
  for (let step = 0; step < 4; step++) await cursor.press("ArrowRight");
  await expect(page.getByText(/vis-03 and vis-07, then delayed both responses by 160 ms/)).toBeVisible();
});

test("invalid verdict links require a new plan before grading", async ({ page }) => {
  await page.goto("/?scenario=PR-03&step=checks");
  const plan = page.getByRole("radio", { name: /Halve the copy deadline/ });
  const replay = page.getByRole("button", { name: "Run recorded replay" });
  await plan.check();
  await replay.click();
  await expect(page.getByText("0 / 2", { exact: true })).toBeVisible();
  const verdict = new URL(page.url());
  for (const [field, value] of [
    ["limit", "2501"],
    ["limit", "16000"],
    ["limit", "invalid"],
    ["limit", "2500.5"],
    ["limit", null],
    ["checks", "integrity_ok,unknown"],
    ["checks", "integrity_ok,integrity_ok"],
    ["checks", "none"],
    ["checks", "x".repeat(513)],
  ] as const) {
    const broken = new URL(verdict);
    if (value === null) broken.searchParams.delete(field);
    else broken.searchParams.set(field, value);
    await page.goto(broken.href);
    await expect(page.getByRole("alert")).toContainText("Invalid test plan");
    await expect(page.getByText("Safe fixes accepted")).toHaveCount(0);
    await expect(replay).toBeDisabled();
  }
  await plan.check();
  await expect(page.getByRole("alert")).toHaveCount(0);
  await replay.click();
  await expect(page.getByText("0 / 2", { exact: true })).toBeVisible();
});

test("older verdict links without checks keep the starter rules and supplied deadline", async ({ page }) => {
  await page.goto("/?scenario=PR-03&step=verdict&limit=2500");
  await expect(page.getByText("0 / 2", { exact: true })).toBeVisible();
  await page.getByRole("link", { name: "Test plan" }).click();
  await page.getByText("Customise checks and time limit", { exact: false }).click();
  await expect(page.getByRole("checkbox", { checked: true })).toHaveCount(5);
  await expect(page.getByRole("slider", { name: /Transfer time limit/ })).toHaveValue("2500");
});

test("keyboard case switching keeps focus across a verdict and two briefs", async ({ page }) => {
  await page.goto("/?scenario=PR-03&step=checks");
  await page.getByRole("radio", { name: /Audit finished files/ }).check();
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.getByText("Safe fixes accepted")).toBeVisible();
  const switcher = page.getByRole("combobox", { name: "Switch case" });
  await switcher.focus();
  for (const id of ["PR-02", "PR-01"]) {
    await page.keyboard.press("ArrowUp");
    await expect(page.getByRole("figure")).toContainText(id);
    await expect(switcher).toBeFocused();
  }
  await page.getByRole("link", { name: "Investigate the retry" }).press("Enter");
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
});

test.describe("without JavaScript", () => {
  test.use({ javaScriptEnabled: false });

  test("the review links to the case starter before replay", async ({ page }) => {
    await page.goto("/");
    const caseLinks = page.getByRole("navigation", { name: "Switch case" });
    await expect(caseLinks.getByRole("link")).toHaveCount(3);
    await caseLinks.getByRole("link", { name: "Model file copies" }).click();
    await expect(page.getByRole("figure")).toContainText("PR-03");
    await caseLinks.getByRole("link", { name: "AI request queue" }).click();
    await expect(page.getByRole("figure")).toContainText("PR-02");
    await page.getByRole("link", { name: "Investigate the wait" }).click();
    await page.getByRole("link", { name: "Choose a test plan" }).click();
    await expect(page.getByRole("button", { name: "Run recorded replay" })).toBeDisabled();
    const challenge = page.getByRole("link", { name: "Try your own code" });
    await expect(challenge).toBeVisible();
    await challenge.click();
    const starter = page.getByRole("link", { name: /Starter project/ });
    await expect(starter).toHaveAttribute("href", "/api/starter/pr02");
    await expect(starter).toHaveAttribute("download", "proofrig-pr02-starter.tar.gz");
  });
});

test("a grade stays current when returning to the submitted draft", async ({ page }) => {
  await page.route("**/_serverFn/**", async (route) => {
    if (route.request().method() !== "POST") {
      await route.continue();
      return;
    }
    await route.fulfill({
      json: {
        result: {
          online: true,
          ok: true,
          passed: true,
          timedOut: false,
          runtime: "podman",
          image: "python:3.14-slim",
          wallTimeMs: 612,
          scenario: "pr01",
          submissionKind: "spec",
          report: {
            scenario: "pr01",
            kind: "spec",
            defects_caught: 8,
            defects_total: 8,
            valid_accepted: 2,
            valid_total: 2,
            false_approvals: [],
            false_rejections: [],
          },
          error: null,
          stderrTail: "",
          stderrTruncated: false,
        } satisfies ContainerGradeResponse,
      },
    });
  });
  await page.goto("/?scenario=PR-01&view=byop");
  const submit = page.getByRole("button", { name: "Run local grader" });
  await expect(submit).toBeEnabled();
  await page.getByRole("button", { name: "Load passing example" }).click();
  const code = page.getByLabel("Python checks (spec.py)");
  const label = page.getByLabel("Submission label");
  const submitted = await code.inputValue();
  const name = await label.inputValue();
  await submit.click();
  const result = page.getByRole("status", { name: "Local grader result" });
  await expect(result).toContainText("PASS");
  await page.getByRole("radio", { name: /Service fix/ }).check();
  await expect(result).toHaveCount(0);
  await page.getByLabel("Python service fix (checkout.py)").fill("edited service");
  await page.getByRole("radio", { name: /Checks/ }).check();
  await expect(code).toHaveValue(submitted);
  await expect(label).toHaveValue(name);
  await expect(result).toContainText("PASS");
  await expect(result).not.toContainText("STALE DRAFT");
  await label.fill("different label");
  await expect(result).toContainText("STALE DRAFT");
  await label.fill(name);
  await expect(result).not.toContainText("STALE DRAFT");
  await code.fill(submitted + "\n# edit");
  await expect(result).toContainText("STALE DRAFT");
  await code.fill(submitted);
  await expect(result).not.toContainText("STALE DRAFT");
});

test("safe fix cards label reference outcomes when the plan rejects both fixes", async ({ page }) => {
  await page.goto("/?scenario=PR-03&step=checks");
  await page.getByRole("radio", { name: /Halve the copy deadline/ }).check();
  await page.getByRole("button", { name: "Run recorded replay" }).click();
  await expect(page.getByText("0 / 2", { exact: true })).toBeVisible();
  await page.getByText("Compare two safe fixes").click();
  const comparison = page.getByRole("region", { name: "Comparison of valid architectures" });
  await expect(comparison.getByText("Reference pass", { exact: true })).toHaveCount(2);
  await expect(comparison.getByText("PASS", { exact: true })).toHaveCount(0);
});

test("the preview sends starter downloads to the grader named by PROOFRIG_GRADER_URL", async ({ request }) => {
  test.skip(process.env["PROOFRIG_WEB_EXTERNAL_SERVER"] === "1", "the external server chooses its own grader");
  expect(graderPort).toBeDefined();
  if (graderPort === undefined) {
    throw new Error("Expected ephemeral graderPort when running managed preview server");
  }
  const archive = Buffer.from([0x1f, 0x8b, 0x08, 0x00]);
  const paths: (string | undefined)[] = [];
  const grader = createServer((req, res) => {
    paths.push(req.url);
    res.writeHead(200, { "Content-Type": "application/gzip" }).end(archive);
  });
  await new Promise<void>((resolve, reject) => {
    grader.once("error", reject).listen(graderPort, "127.0.0.1", resolve);
  });
  try {
    const response = await request.get("/api/starter/pr01");
    expect(response.status()).toBe(200);
    expect(await response.body()).toEqual(archive);
    expect(paths).toEqual(["/api/starters/pr01.tar.gz"]);
  } finally {
    await new Promise((resolve) => {
      grader.close(resolve);
    });
  }
});
