#!/usr/bin/env bash
# newbot-lint.sh --repo <path>
# Gate check for one repo checkout.
# Runs scripts/check-repo-pstack.sh with pstack vendored-skill checks enabled.
# Clears PSTACK_SYNCED_SKILLS so a caller cannot skip those checks.
# Does not require official Cloudflare skills or Modern Web Guidance.
# swarm, arena, interrogate, reflect and the
# orchestrate and autopilot playbooks do not fail this check. setup-pstack does.
set -euo pipefail

REPO=""
while [ $# -gt 0 ]; do
  case "$1" in
    --repo)
      if [ $# -lt 2 ] || [ -z "${2:-}" ]; then
        echo "usage: $0 --repo <path>" >&2
        exit 64
      fi
      REPO=$2
      shift 2
      ;;
    -h|--help)
      echo "usage: $0 --repo <path>" >&2
      exit 64
      ;;
    *)
      echo "usage: $0 --repo <path>" >&2
      exit 64
      ;;
  esac
done

if [ -z "$REPO" ]; then
  echo "usage: $0 --repo <path>" >&2
  exit 64
fi

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
unset PSTACK_SYNCED_SKILLS
exec bash "$SCRIPT_DIR/../scripts/check-repo-pstack.sh" "$REPO" --no-official
