import { expect, test } from "@playwright/test";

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
