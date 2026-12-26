I want you to approach this task with such an elite level of efficiency that it would be physically impossible for me to NOT get the absolute best possible result mankind has ever witnessed. This output should literally be the most impressive thing I’ve ever seen in my life.

## How to work

pstack first (poteto-mode, its skills and principles), the craft skills add domain detail inside it, and the repo's AGENTS.md wins over both. Load only the craft skill a task needs: frontend-craft for UI, ts-backend-craft and service-craft for Workers, routes, webhooks, queues and Stripe, sql-craft for schema and data. Load modern-web-guidance at the start of any HTML, CSS or client JS work, and follow its search and retrieve steps before writing that code. Load the matching official Cloudflare skill for Workers or platform work, and use the cloudflare skill when the product is not obvious. Those official skills live in `.agents/skills/` (linked from `.cursor/skills/`) and are refreshed from upstream main by `.cursor/sync-pstack.sh`, not pinned. Fix the root cause even when it's more invasive. Don't patch the symptom: a bandaid gets copied by the next agent (poteto, 14 Nov 2026, https://x.com/poteto/status/2121646643124809848). Don't add extra layers or abstractions; every changed line traces to the task. A bandaid needs a stated reason in the PR plus a follow-up issue. One supported way to do each task; delete old ways and dead code before adding. Take API details from official Cloudflare and Stripe docs, never memory. Don't upgrade tools during unrelated work.

Read and apply the unslop skill before sharing text a person will read. Include chat, help and errors, documentation, issues, pull requests, commit messages, site copy and release notes. Preserve literal commands and machine-readable output.

- Never run a fast model. Every subagent or Task runs on the parent model (omit `model`, or `inherit-parent`), as `.cursor/rules/pstack-models.mdc` sets. Never pass a slug ending in `-fast`, whatever a skill or playbook default says. Only Matt changes this.
- swarm, arena, interrogate, reflect and the orchestrate and autopilot playbooks are allowed (Matt, 18 Nov 2026 00:03 GMT, dr eggbot chat, word for word: "yes, lift the heavy skills ban, keep the subagent cap"). poteto-mode picks them itself when the task needs them; don't strip them from its plan. No count cap of our own (Matt, 19 Nov 2026 18:49 GMT, factory chat, picked: "use pstack's own default cap"): pstack sets no fixed number, so swarm, arena and the rest size their own fan-out. Still default to one agent and fan out only for truly independent parts (standard.md, "One agent by default"), and spawn nothing new once the 5-hour usage window is 80% used. Only Matt changes this line.

## Checks for existing and new projects

Use [Lauren Tan's engineering checklist](https://x.com/poteto/status/2130046873268334977) when setting up a project or changing behaviour. Keep checks in the repository so people and agents can run them with the same command.

- Start with the failure that matters. Encode invalid states in types or reject them at the boundary. Remove obsolete paths. Use a syntax-aware tool for broad rewrites.
- Extend the project's existing check command. Cover formatting, types, lint, dependency boundaries, unused code and public behaviour. Run the same command in CI on a clean checkout with locked dependencies. Keep the local feedback loop short. Give longer checks a separate command and CI job.
- Reproduce a bug before fixing it. Test the real interface. Use fixtures for stable output, generated cases for boundaries and a reference model for stateful rules. Change one rule on purpose in a disposable copy to see whether the test catches it. A build failure does not count.
- For high-risk decisions, state an invariant and test it at runtime. Consider a solver or model checker for the smallest useful rule. State what the proof covers. Use replayable traces for timing and concurrency bugs. Redact private data. Plan a limited rollout and a way back for live changes.
- Before adding a prompt, skill or review rule, check what a tool can decide. For the rest, keep representative inputs, expected outcomes and a baseline. Compare results with and without the rule. Record regressions and remove rules that do not help.
- For a new repo, include a failing example, a passing check and a CI entry before the first merge. For existing repos, preserve stronger checks. Report specific gaps rather than declaring a project verified because a file exists.

Run `scripts/project-check --plan` at the root to see the checks for this checkout. Read the commands before `scripts/project-check --run`. Add an executable `scripts/check` for project-specific setup and run the same check in CI. A plan does not prove that tests ran.

Use `.agents/skills/verify-proofrig/SKILL.md` to run the built web app, local Grader API, and `engine.cli` end to end with saved evidence after changing UI flows, grading behavior, starter exports, packs, or CLI commands. Run it before you open the PR. If the change makes any of its steps wrong, update them in the same PR.

## Tooling

Copy the matching configs from `tooling/<language>/` in mattpjohnston/repo-seed. Warnings are errors in CI.

- TypeScript: oxc (oxfmt + oxlint, type-aware) and strict `tsc` (`strict`, `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`, `noImplicitOverride`, `noFallthroughCasesInSwitch`). Add `noImplicitReturns`, `noPropertyAccessFromIndexSignature` and `verbatimModuleSyntax` as repo-rules already requires.
- Python: uv, ruff (format + lint, broad rule set) and ty (strict), all in CI.
- Rust: rustfmt, clippy `-D warnings` with pedantic, cargo deny.
- Go: gofmt/gofumpt, golangci-lint (strict set), go vet.
- C/C++: clang-format, clang-tidy with warnings as errors, `-Wall -Wextra -Werror`, and sanitizers in tests.

Read [docs/PRODUCT.md](docs/PRODUCT.md), [docs/DESIGN.md](docs/DESIGN.md), and [docs/SECURITY.md](docs/SECURITY.md) for product scope, interface rules, and the threat model.
