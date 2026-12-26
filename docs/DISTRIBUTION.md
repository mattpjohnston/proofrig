# ProofRig distribution

ProofRig distributes a Python CLI package installed with `uv tool install`, an offline OCI grader image published to GitHub Container Registry, and a Cloudflare Workers web build checked through Build Output v1 dry runs.

## CLI packaging and installation

`pyproject.toml` configures `uv_build` as the PEP 517 build backend and packages only the `engine` module. The wheel excludes `tests`, `apps`, `docs`, `scenarios`, `packaging`, `scripts`, and `tools`.

The distribution installs two command entry points:

- `proofrig` runs `engine.cli:main` for `init`, `grade`, `pack`, `eval`, and `serve`.
- `proofrig-oap-scorer` runs `engine.oap_scorer:main` for Open Agent Platform scorer integration.

### Install from a GitHub release

Download the wheel and `SHA256SUMS.txt` from the GitHub Release for the target tag, verify the checksum, and install the CLI into your `uv` tool environment:

```sh
sha256sum -c --ignore-missing SHA256SUMS.txt
uv tool install --python 3.14 ./proofrig-0.1.0-py3-none-any.whl
proofrig --help
```

To install directly from a local checkout (note: `uv tool install .` skips `scripts/build-release`'s bundled report template and build commit metadata, so use a built release wheel for standalone `proofrig pack export-public-repo`):

```sh
uv tool install --python 3.14 .
```

### Build and verify reproducible release artifacts

Run `scripts/build-release` to produce the wheel, source distribution, sorted `SHA256SUMS.txt`, and `release-manifest.json`:

```sh
./scripts/build-release --out-dir ./dist
```

The script reads `SOURCE_DATE_EPOCH` from the environment or derives it from `git log -1 --format=%ct`. Each build stages only `pyproject.toml`, `README.md`, any `LICENSE*` files, and clean Python files under `engine/`.

To prove reproducibility across two clean temporary builds and run an isolated `uv tool install` smoke check without modifying host user tools:

```sh
./scripts/build-release --verify-reproducible
```

Pass `--version <ver>` to stamp a PEP 440 release version such as `v0.1.0` or `v0.1.0rc1` inside the temporary build staging directory without editing the repository's `pyproject.toml`.

## Offline OCI grader image

`packaging/grader.Containerfile` defines a minimal non-root Python 3.14 image based on `docker.io/library/python:3.14-slim`. It sets OCI image labels, enables `PYTHONDONTWRITEBYTECODE=1`, points `HOME` and `TMPDIR` to `/tmp`, sets sticky `1777` permissions on `/tmp`, and runs as non-root user `proofrig` with UID 10001. The image is also compatible with `engine/sandbox/runtime.py`, which runs containers under `--user 65534:65534`, `--network=none`, `--read-only`, and `--cap-drop=ALL`.

### Build and verify locally

Ensure `docker.io/library/python:3.14-slim` is present in Podman or Docker, then build `proofrig-grader:local` and write its immutable `sha256:` image ID:

```sh
./scripts/build-grader-image --tag local --digest-out /tmp/proofrig-grader.digest
```

Set `PROOFRIG_CONTAINER_RUNTIME` to `podman`, `docker`, or `auto` to choose the container runtime. The script verifies that Python 3.14 runs inside the built image under `--network=none --read-only --cap-drop=ALL --pull=never` as both `proofrig` and `65534:65534`, and confirms that `/work` rejects writes while `/tmp` remains writable.

### Pin a published GHCR image by digest

Tag releases push `ghcr.io/mattpjohnston/proofrig-grader:<tag>` and print the immutable `@sha256:<digest>` reference in the workflow summary. Pull the pinned image once while online, then pass the exact pinned reference to offline ProofRig commands:

```sh
podman pull ghcr.io/mattpjohnston/proofrig-grader@sha256:<digest>
proofrig grade --scenario pr01 --kind fix --file checkout.py \
  --image ghcr.io/mattpjohnston/proofrig-grader@sha256:<digest>
```

The same `--image` flag applies to `proofrig eval` and `proofrig serve`.

## Cloudflare Workers deployment checks

`apps/web` builds a TanStack Start worker through `@cloudflare/vite-plugin` into Build Output v1 under `apps/web/.cloudflare/output/v1` and keeps `apps/web/wrangler.jsonc` aligned with `apps/web/cloudflare.config.ts`.

Run the repeatable pre-deploy verification script before any live deployment:

```sh
./scripts/check-web-deploy
```

Pass `--skip-build` to validate an existing Build Output v1 tree without rebuilding. The script performs four non-destructive checks:

1. Verifies parity between `apps/web/wrangler.jsonc` and `apps/web/cloudflare.config.ts` for worker name, compatibility date, compatibility flags, entrypoint, and observability setting.
2. Runs `pnpm --dir apps/web run build` unless `--skip-build` is set.
3. Confirms that Build Output v1 contains `config.json`, matching `worker.config.json`, the compiled server worker bundle, non-empty client `.js` and `.css` bundles, and byte-identical copies of `sans.woff2`, `paper.woff2`, `OFL-instrument-sans.txt`, and `OFL-paper-mono.txt`.
4. Runs `pnpm --dir apps/web exec cf deploy --dry-run --prebuilt` inside a temporary `HOME` with Cloudflare credential variables unset so no live account can be modified.

Live deployment remains an explicit manual step once checks pass:

```sh
CLOUDFLARE_API_TOKEN="<token>" pnpm --dir apps/web exec cf deploy --prebuilt
```

## GitHub release workflow

`.github/workflows/release.yml` runs on `v*` tag pushes and manual `workflow_dispatch` dry runs. Top-level permissions stay restricted to `contents: read`.

- `verify` runs on both triggers. It executes `./scripts/check`, `./scripts/build-release --verify-reproducible`, `./scripts/build-grader-image`, and `./scripts/check-web-deploy`.
- `publish` runs only on `v*` tag pushes after `verify` succeeds, with `contents: write`. It rebuilds and verifies the wheel and source distribution and creates the GitHub Release with the wheel, source distribution, `SHA256SUMS.txt`, and `release-manifest.json`.
- `publish-grader-image` runs only on `v*` tag pushes after `verify` succeeds, with `packages: write`. It builds, verifies, and pushes `ghcr.io/mattpjohnston/proofrig-grader:<tag>` and records the pushed `@sha256:` digest.
