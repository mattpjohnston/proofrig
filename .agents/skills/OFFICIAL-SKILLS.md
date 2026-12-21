# Official skills (vendored)

These folders under `.agents/skills/` (and the symlinks of the same name under `.cursor/skills/`) are vendored from upstream main, not pinned. The next run of `.cursor/sync-pstack.sh` replaces them with the current main of each repo. Do not edit them by hand.

- [cloudflare/skills](https://github.com/cloudflare/skills) at commit `632f781b4a1f889050af7dbf70e83375135ba1ad` (last changed 2026-12-17T15:34:57-03:00; last synced 2026-12-21, Europe/London)
- [GoogleChrome/modern-web-guidance](https://github.com/GoogleChrome/modern-web-guidance) at commit `f86bda736bdb4cf7391e097b74adb0c2c8b700d0` (last changed 2026-12-14T14:54:42Z; last synced 2026-12-21, Europe/London). Only `SKILL.md` is vendored; the skill loads current guides with `npx -y modern-web-guidance@latest`. chrome-extensions is not vendored here (it ships in the Claude Code plugin).

Skills in this copy: agents-sdk artifacts basin cf-cli cloudflare cloudflare-app-bootstrap cloudflare-email-service cloudflare-one cloudflare-one-migrations durable-objects flagship frameworks-on-cloudflare gateway-workers k2 nextjs-on-cloudflare programmable-flow-protection sandbox-migrate-to-next sandbox-next sandbox-stable turnstile-spin web-perf workers-best-practices workers-development workers-profiling wrangler modern-web-guidance
