#!/usr/bin/env bash
# sync-pstack.sh [repo-path] [--allow-synced-skills] [--require-vendor] [--no-official]
# Pull the latest published pstack into this repo.
# Skills land in .cursor/skills/, or in .cursor/pstack-fallback/ when that
# directory already exists. The last-synced record is always
# .cursor/skills/PSTACK.md (not a pin).
# --no-official, or the file .cursor/.no-official-skills, skips Cloudflare
# skills and Modern Web Guidance. Those repos keep .agents/ absent.
#
# Latest published means github.com/cursor/plugins pstack on main, or a
# newer GitHub release if one exists. As of 14 Nov 2026 there are no
# pstack releases, so main is used. The commit recorded is the latest
# commit that actually touched the pstack/ folder, not an unrelated
# monorepo HEAD.
#
# --allow-synced-skills or PSTACK_SYNCED_SKILLS=1: do not vendor skills;
# still make sure pstack-models.mdc is present. --require-vendor wins.
# Exit 0 always on success. Prints UNCHANGED, UPDATED or SKIPPED-VENDOR.
set -euo pipefail

ALLOW_SYNCED=0
REQUIRE_VENDOR=0
NO_OFFICIAL=0
REPO=""
USAGE="usage: $0 [repo-path] [--allow-synced-skills] [--require-vendor] [--no-official]"

for arg in "$@"; do
  case "$arg" in
    --allow-synced-skills) ALLOW_SYNCED=1 ;;
    --require-vendor) REQUIRE_VENDOR=1 ;;
    --no-official) NO_OFFICIAL=1 ;;
    -h|--help)
      echo "$USAGE" >&2
      exit 64
      ;;
    -*)
      echo "$USAGE" >&2
      exit 64
      ;;
    *)
      if [ -n "$REPO" ]; then
        echo "$USAGE" >&2
        exit 64
      fi
      REPO=$arg
      ;;
  esac
done

if [ "${PSTACK_SYNCED_SKILLS:-}" = "1" ] && [ "$REQUIRE_VENDOR" -eq 0 ]; then
  ALLOW_SYNCED=1
fi
# --require-vendor wins over --allow-synced-skills and PSTACK_SYNCED_SKILLS.
if [ "$REQUIRE_VENDOR" -eq 1 ]; then
  ALLOW_SYNCED=0
fi

if [ -z "$REPO" ]; then
  REPO=.
fi
REPO=$(cd "$REPO" && pwd)

if [ -f "$REPO/.cursor/.no-official-skills" ]; then
  NO_OFFICIAL=1
fi

# The last-synced record stays at .cursor/skills/PSTACK.md. Starters already
# point there. Skill files refresh into .cursor/pstack-fallback/ when that
# directory exists, and into .cursor/skills/ otherwise.
pstack_md="$REPO/.cursor/skills/PSTACK.md"
if [ -d "$REPO/.cursor/pstack-fallback" ]; then
  LAYOUT=fallback
  dest_skills="$REPO/.cursor/pstack-fallback/skills"
  dest_agents="$REPO/.cursor/pstack-fallback/agents"
  licence_ref='.cursor/pstack-fallback/skills/PSTACK-LICENSE'
else
  LAYOUT=skills
  dest_skills="$REPO/.cursor/skills"
  dest_agents="$REPO/.cursor/agents"
  licence_ref='.cursor/skills/PSTACK-LICENSE'
fi

SEED_MDC=""
# Prefer a seed checkout next to this script, then the box copy, then leave mdc as-is.
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -f "$SCRIPT_DIR/rules/pstack-models.mdc" ]; then
  SEED_MDC="$SCRIPT_DIR/rules/pstack-models.mdc"
elif [ -f /workspace/repo-seed/.cursor/rules/pstack-models.mdc ]; then
  SEED_MDC=/workspace/repo-seed/.cursor/rules/pstack-models.mdc
elif [ -f /workspace/pstack-models/pstack-models.mdc ]; then
  SEED_MDC=/workspace/pstack-models/pstack-models.mdc
fi

mkdir -p "$REPO/.cursor/rules" "$REPO/.cursor/skills" "$REPO/.cursor/agents"
if [ ! -f "$REPO/.cursor/rules/pstack-models.mdc" ] && [ -n "$SEED_MDC" ]; then
  cp "$SEED_MDC" "$REPO/.cursor/rules/pstack-models.mdc"
fi
# Keep a copy of this script in the repo so later syncs don't need the seed.
if [ "$SCRIPT_DIR/sync-pstack.sh" != "$REPO/.cursor/sync-pstack.sh" ]; then
  cp "$0" "$REPO/.cursor/sync-pstack.sh"
  chmod +x "$REPO/.cursor/sync-pstack.sh"
fi

if [ "$ALLOW_SYNCED" -eq 1 ]; then
  echo "SKIPPED-VENDOR $REPO (synced skills; mdc kept). Vendoring is the fallback until a test agent confirms synced skills load."
  exit 0
fi

# setup-pstack rewrites .cursor/rules/pstack-models.mdc, which only Matt changes.
# Every other skill and playbook is copied, including swarm, arena, interrogate,
# reflect, and the orchestrate and autopilot playbooks.
EXCL_SKILLS="setup-pstack"

TMP=$(mktemp -d)
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT

# Public repo; no token needed. Never print tokens if a helper has one.
git clone --depth 50 --filter=blob:none --sparse https://github.com/cursor/plugins.git "$TMP/plugins" >/dev/null
git -C "$TMP/plugins" sparse-checkout set pstack
# depth 50 is enough to find the last pstack-touching commit on a shallow clone;
# deepen if log can't see it.
if ! git -C "$TMP/plugins" log -1 --format=%H -- pstack >/dev/null 2>&1; then
  git -C "$TMP/plugins" fetch --depth 200 origin main >/dev/null
fi

PSTACK_COMMIT=$(git -C "$TMP/plugins" log -1 --format=%H -- pstack)
PSTACK_DATE=$(git -C "$TMP/plugins" log -1 --format=%cI -- pstack)
VERSION=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["version"])' "$TMP/plugins/pstack/.cursor-plugin/plugin.json")
SYNCED=$(TZ=Europe/London date +%Y-%m-%d)

CURRENT=""
current_record="$pstack_md"
if [ ! -f "$current_record" ] && [ -f "$REPO/.cursor/pstack-fallback/PSTACK.md" ]; then
  current_record="$REPO/.cursor/pstack-fallback/PSTACK.md"
fi
if [ -f "$current_record" ]; then
  CURRENT=$(grep -Eo 'at commit `[0-9a-f]{7,}`' "$current_record" | head -1 | tr -d '`' | awk '{print $3}' || true)
fi

src_skills="$TMP/plugins/pstack/skills"
src_agents="$TMP/plugins/pstack/agents"
mkdir -p "$dest_skills" "$dest_agents"

is_excluded() {
  for s in $EXCL_SKILLS; do
    [ "$1" = "$s" ] && return 0
  done
  return 1
}

# Copy upstream skills, skipping exclusions. Leave local verify-* and *-craft alone.
if [ -d "$src_skills" ]; then
  for entry in "$src_skills"/*; do
    name=$(basename "$entry")
    if is_excluded "$name"; then
      rm -rf "$dest_skills/$name"
      continue
    fi
    if [ -d "$entry" ]; then
      rm -rf "$dest_skills/$name"
      cp -a "$entry" "$dest_skills/$name"
    else
      cp -a "$entry" "$dest_skills/$name"
    fi
  done
fi

if [ -d "$src_agents" ]; then
  mkdir -p "$dest_agents"
  for entry in "$src_agents"/*; do
    [ -e "$entry" ] || continue
    name=$(basename "$entry")
    rm -rf "$dest_agents/$name"
    cp -a "$entry" "$dest_agents/$name"
  done
fi

# Licence
if [ -f "$TMP/plugins/pstack/LICENSE" ]; then
  cp "$TMP/plugins/pstack/LICENSE" "$dest_skills/PSTACK-LICENSE"
elif [ -f "$TMP/plugins/LICENSE" ]; then
  cp "$TMP/plugins/LICENSE" "$dest_skills/PSTACK-LICENSE"
fi

for s in $EXCL_SKILLS; do
  rm -rf "$dest_skills/$s"
done

if [ "$LAYOUT" = "fallback" ]; then
  cat > "$pstack_md" <<MD
# pstack (vendored)

These skill folders under \`.cursor/pstack-fallback/skills/\` and the agents under \`.cursor/pstack-fallback/agents/\` are vendored unchanged from [cursor/plugins](https://github.com/cursor/plugins) \`pstack\` **${VERSION}** at commit \`${PSTACK_COMMIT}\` (pstack last changed ${PSTACK_DATE}; last synced ${SYNCED}, Europe/London). This is a last-synced record, not a pin: the next run of \`.cursor/sync-pstack.sh\` pulls the latest published pstack (cursor/plugins main, or a newer pstack release if one exists). Do not edit them by hand. Licence text is in \`${licence_ref}\`.

Left out on purpose is setup-pstack. It rewrites \`.cursor/rules/pstack-models.mdc\`, which only Matt changes. Leave it out again when you re-sync. Copy every other skill and playbook.
MD
else
  cat > "$pstack_md" <<MD
# pstack (vendored)

These skill folders (everything under \`.cursor/skills/\` except \`verify-*\`, the \`*-craft\` skills, and \`CRAFT.md\`) and the agents under \`.cursor/agents/\` are vendored unchanged from [cursor/plugins](https://github.com/cursor/plugins) \`pstack\` **${VERSION}** at commit \`${PSTACK_COMMIT}\` (pstack last changed ${PSTACK_DATE}; last synced ${SYNCED}, Europe/London). This is a last-synced record, not a pin: the next run of \`.cursor/sync-pstack.sh\` pulls the latest published pstack (cursor/plugins main, or a newer pstack release if one exists). Do not edit them by hand. Licence text is in \`${licence_ref}\`.

Left out on purpose is setup-pstack. It rewrites \`.cursor/rules/pstack-models.mdc\`, which only Matt changes. Leave it out again when you re-sync. Copy every other skill and playbook.
MD
fi

if [ ! -f "$dest_skills/poteto-mode/playbooks/orchestrate.md" ]; then
  printf '\n%s\n' "pstack ${VERSION} at commit ${PSTACK_COMMIT} has no poteto-mode/playbooks/orchestrate.md." >> "$pstack_md"
fi
# One record. A copy under the fallback tree would stay stale after this write.
rm -f "$REPO/.cursor/pstack-fallback/PSTACK.md"


# Official skills from upstream main, never pinned: Cloudflare skills and
# Modern Web Guidance. Files live in .agents/skills/. A relative symlink in
# .cursor/skills/ lets Cursor cloud agents that only scan that tree find them
# without a second copy of the files. Leave pstack, verify-*, *-craft, CRAFT.md
# and PSTACK.md in .cursor/skills/ alone.
if [ "$NO_OFFICIAL" -eq 0 ]; then
OFFICIAL_AGENTS="$REPO/.agents/skills"
OFFICIAL_CURSOR="$REPO/.cursor/skills"
mkdir -p "$OFFICIAL_AGENTS" "$OFFICIAL_CURSOR"

clone_sparse() {
  local url=$1 dest=$2
  shift 2
  git clone --depth 1 --filter=blob:none --sparse "$url" "$dest" >/dev/null
  git -C "$dest" sparse-checkout set "$@"
}

link_into_cursor() {
  local name=$1
  local dest="$OFFICIAL_CURSOR/$name"
  local target="../../.agents/skills/$name"
  # Do not replace pstack-owned or local craft/verify folders with a link.
  case "$name" in
    PSTACK.md|PSTACK-LICENSE|CRAFT.md|verify-*|*-craft|pstack) return 0 ;;
  esac
  if [ -e "$dest" ] && [ ! -L "$dest" ]; then
    # A real directory already in .cursor/skills/ for this name: leave it if it
    # is not one of our official skills, otherwise replace after a .bak copy.
    mv "$dest" "$dest.bak-$(date +%Y%m%d%H%M%S)"
  fi
  ln -sfn "$target" "$dest"
}

OFFICIAL_TMP=$(mktemp -d)
official_cleanup() { rm -rf "$OFFICIAL_TMP"; }
trap 'cleanup; official_cleanup' EXIT

clone_sparse https://github.com/cloudflare/skills.git "$OFFICIAL_TMP/cloudflare" skills
clone_sparse https://github.com/GoogleChrome/modern-web-guidance.git "$OFFICIAL_TMP/mwg" skills/modern-web-guidance

CF_COMMIT=$(git -C "$OFFICIAL_TMP/cloudflare" rev-parse HEAD)
CF_DATE=$(git -C "$OFFICIAL_TMP/cloudflare" log -1 --format=%cI)
MWG_COMMIT=$(git -C "$OFFICIAL_TMP/mwg" rev-parse HEAD)
MWG_DATE=$(git -C "$OFFICIAL_TMP/mwg" log -1 --format=%cI)

OFFICIAL_NAMES=""
if [ -d "$OFFICIAL_TMP/cloudflare/skills" ]; then
  for entry in "$OFFICIAL_TMP/cloudflare/skills"/*; do
    [ -d "$entry" ] || continue
    name=$(basename "$entry")
    rm -rf "$OFFICIAL_AGENTS/$name"
    cp -a "$entry" "$OFFICIAL_AGENTS/$name"
    link_into_cursor "$name"
    OFFICIAL_NAMES="$OFFICIAL_NAMES $name"
  done
fi

# Modern Web Guidance: SKILL.md is the interface; guides stay out of the repo
# because the skill fetches current guidance with npx modern-web-guidance@latest.
rm -rf "$OFFICIAL_AGENTS/modern-web-guidance"
mkdir -p "$OFFICIAL_AGENTS/modern-web-guidance"
cp "$OFFICIAL_TMP/mwg/skills/modern-web-guidance/SKILL.md" "$OFFICIAL_AGENTS/modern-web-guidance/SKILL.md"
link_into_cursor modern-web-guidance
OFFICIAL_NAMES="$OFFICIAL_NAMES modern-web-guidance"

SYNCED_OFF=$(TZ=Europe/London date +%Y-%m-%d)
cat > "$OFFICIAL_AGENTS/OFFICIAL-SKILLS.md" <<MD
# Official skills (vendored)

These folders under \`.agents/skills/\` (and the symlinks of the same name under \`.cursor/skills/\`) are vendored from upstream main, not pinned. The next run of \`.cursor/sync-pstack.sh\` replaces them with the current main of each repo. Do not edit them by hand.

- [cloudflare/skills](https://github.com/cloudflare/skills) at commit \`${CF_COMMIT}\` (last changed ${CF_DATE}; last synced ${SYNCED_OFF}, Europe/London)
- [GoogleChrome/modern-web-guidance](https://github.com/GoogleChrome/modern-web-guidance) at commit \`${MWG_COMMIT}\` (last changed ${MWG_DATE}; last synced ${SYNCED_OFF}, Europe/London). Only \`SKILL.md\` is vendored; the skill loads current guides with \`npx -y modern-web-guidance@latest\`. chrome-extensions is not vendored here (it ships in the Claude Code plugin).

Skills in this copy:${OFFICIAL_NAMES}
MD
  OFFICIAL_STATUS="official skills cloudflare ${CF_COMMIT} mwg ${MWG_COMMIT}"
else
  OFFICIAL_STATUS="official skills skipped"
fi

if [ "$CURRENT" = "$PSTACK_COMMIT" ]; then
  echo "UNCHANGED $REPO pstack ${VERSION} commit ${PSTACK_COMMIT}; ${OFFICIAL_STATUS}"
else
  echo "UPDATED $REPO pstack ${VERSION} commit ${PSTACK_COMMIT} (was ${CURRENT:-none}) last-synced ${SYNCED}; ${OFFICIAL_STATUS}"
fi
exit 0
