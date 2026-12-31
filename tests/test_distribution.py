"""Contract tests for ProofRig packaging, OCI grader image, web deploy checks, and release workflow."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import tomllib
import unittest
import zipfile
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent

_JSONC_TOKEN_RE = re.compile(
    r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/',
    re.DOTALL,
)
_TRAILING_COMMA_RE = re.compile(
    r'("(?:\\.|[^"\\])*")|,\s*(?=[}\]])',
)
_JS_OBJECT_KEY_RE = re.compile(
    r'("(?:\\.|[^"\\])*")|([\{,]\s*)([A-Za-z_$][A-Za-z0-9_$]*)(\s*:)',
)
_FORBIDDEN_ARCHIVE_PREFIXES = ("tests/", "apps/", "docs/", "scenarios/", "packaging/", "scripts/", "tools/")
_PRIVATE_SCENARIO_ARCHIVE_RE = re.compile(
    r"^(?:engine/pr(?:0[4-9]|[1-9][0-9])_|engine/sandbox/guest_pr(?:0[4-9]|[1-9][0-9])_)"
)


def _strip_jsonc(raw: str) -> str:
    """Strip // and /* */ comments plus trailing commas outside JSON string literals."""
    no_comments = _JSONC_TOKEN_RE.sub(lambda m: m.group(0) if m.group(0).startswith('"') else "", raw)
    return _TRAILING_COMMA_RE.sub(lambda m: m.group(1) or "", no_comments)


def _parse_cloudflare_config_ts(path: Path) -> dict[str, Any]:
    """Parse apps/web/cloudflare.config.ts worker object without requiring external JS tools."""
    text = path.read_text(encoding="utf-8")
    match = re.search(r"export\s+default\s+(\{.*\})\s+satisfies\s+CloudflareConfig\s*;", text, re.DOTALL)
    if match is None:
        raise AssertionError(f"Could not parse export default object in {path}")
    body = _strip_jsonc(match.group(1))
    json_ready = _JS_OBJECT_KEY_RE.sub(
        lambda m: m.group(1) if m.group(1) is not None else f'{m.group(2)}"{m.group(3)}"{m.group(4)}',
        body,
    )
    parsed = json.loads(json_ready)
    if not isinstance(parsed, dict):
        raise AssertionError("cloudflare.config.ts root export must be a mapping")
    return parsed


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _verify_archive_contents(wheel_path: Path, sdist_path: Path, version: str) -> None:
    assert wheel_path.is_file()
    assert sdist_path.is_file()

    with zipfile.ZipFile(wheel_path) as zf:
        wheel_names = zf.namelist()
        assert "engine/cli.py" in wheel_names
        assert "engine/sandbox/runtime.py" in wheel_names
        assert "engine/pr01_checkout/starter.py" in wheel_names
        assert f"proofrig-{version}.dist-info/licenses/LICENSE" in wheel_names
        for name in wheel_names:
            assert not name.startswith(_FORBIDDEN_ARCHIVE_PREFIXES), f"Unexpected wheel path: {name}"
            assert not _PRIVATE_SCENARIO_ARCHIVE_RE.match(name), f"Private scenario leaked into wheel: {name}"
        entry_points = zf.read(f"proofrig-{version}.dist-info/entry_points.txt").decode("utf-8")
        assert "proofrig = engine.cli:main" in entry_points
        assert "proofrig-oap-scorer = engine.oap_scorer:main" in entry_points

    with tarfile.open(sdist_path, "r:gz") as tf:
        sdist_names = tf.getnames()
        assert f"proofrig-{version}/pyproject.toml" in sdist_names
        assert f"proofrig-{version}/README.md" in sdist_names
        assert f"proofrig-{version}/LICENSE" in sdist_names
        assert f"proofrig-{version}/engine/cli.py" in sdist_names
        for name in sdist_names:
            rel = name.split("/", 1)[1] if "/" in name else ""
            assert not rel.startswith(_FORBIDDEN_ARCHIVE_PREFIXES), f"Unexpected sdist path: {name}"
            assert not _PRIVATE_SCENARIO_ARCHIVE_RE.match(rel), f"Private scenario leaked into sdist: {name}"


class DistributionContractTests(unittest.TestCase):
    def test_pyproject_packaging_and_entrypoints(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

        build_system = pyproject.get("build-system", {})
        assert build_system.get("build-backend") == "uv_build"
        assert any(str(req).startswith("uv_build") for req in build_system.get("requires", []))

        project = pyproject["project"]
        assert project["name"] == "proofrig"
        assert project["requires-python"] == ">=3.14"
        assert project["scripts"] == {
            "proofrig": "engine.cli:main",
            "proofrig-oap-scorer": "engine.oap_scorer:main",
        }

        uv_cfg = pyproject["tool"]["uv"]
        assert uv_cfg["package"] is True
        backend_cfg = uv_cfg["build-backend"]
        assert backend_cfg["module-root"] == ""
        assert backend_cfg["module-name"] == "engine"
        private_excludes = (
            "engine/pr0[4-9]_*/**",
            "engine/pr[1-9][0-9]_*/**",
            "engine/sandbox/guest_pr0[4-9]_*.py",
            "engine/sandbox/guest_pr[1-9][0-9]_*.py",
        )
        excluded = set(backend_cfg["source-exclude"])
        for required_exclude in ("tests/**", "apps/**", "docs/**", *private_excludes):
            assert required_exclude in excluded
        wheel_excluded = set(backend_cfg.get("wheel-exclude", []))
        for required_exclude in private_excludes:
            assert required_exclude in wheel_excluded

    def test_private_scenarios_excluded_from_wheel_and_sdist(self) -> None:
        with tempfile.TemporaryDirectory(prefix="proofrig-private-exclude-") as tmp:
            tmp_path = Path(tmp)
            stage_src = tmp_path / "src"
            stage_src.mkdir()
            shutil.copyfile(REPO_ROOT / "pyproject.toml", stage_src / "pyproject.toml")
            shutil.copyfile(REPO_ROOT / "README.md", stage_src / "README.md")
            shutil.copyfile(REPO_ROOT / "LICENSE", stage_src / "LICENSE")
            shutil.copytree(
                REPO_ROOT / "engine",
                stage_src / "engine",
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )

            for pkg_name in ("pr04_dummy", "pr05_dummy", "pr06_dummy", "pr07_dummy", "pr08_dummy", "pr10_dummy"):
                pkg_dir = stage_src / "engine" / pkg_name
                pkg_dir.mkdir(parents=True, exist_ok=True)
                (pkg_dir / "__init__.py").write_text('"""Dummy private scenario."""\n', encoding="utf-8")
                (pkg_dir / "secret.py").write_text("PRIVATE_SENTINEL = 'withheld'\n", encoding="utf-8")
                nested = pkg_dir / "nested"
                nested.mkdir(parents=True, exist_ok=True)
                (nested / "payload.py").write_text("NESTED_SECRET = True\n", encoding="utf-8")

            sandbox_dir = stage_src / "engine" / "sandbox"
            sandbox_dir.mkdir(parents=True, exist_ok=True)
            for guest_name in ("guest_pr04_runner.py", "guest_pr08_runner.py", "guest_pr10_runner.py"):
                (sandbox_dir / guest_name).write_text("PRIVATE_RUNNER = 'withheld'\n", encoding="utf-8")

            sdist_out = tmp_path / "dist-sdist"
            wheel_out = tmp_path / "dist-wheel"
            sdist_out.mkdir()
            wheel_out.mkdir()

            # Build sdist and direct wheel independently so both source-exclude and wheel-exclude are proven.
            for build_flag, out_dir in (("--sdist", sdist_out), ("--wheel", wheel_out)):
                proc = subprocess.run(
                    ["uv", "build", build_flag, "--out-dir", str(out_dir), str(stage_src)],
                    cwd=REPO_ROOT,
                    capture_output=True,
                    text=True,
                    timeout=60.0,
                    check=False,
                )
                assert proc.returncode == 0, f"uv build {build_flag} failed:\n{proc.stdout}\n{proc.stderr}"

            wheel_path = next(wheel_out.glob("*.whl"))
            sdist_path = next(sdist_out.glob("*.tar.gz"))
            _verify_archive_contents(wheel_path, sdist_path, "0.1.0")

            with zipfile.ZipFile(wheel_path) as zf:
                wheel_names = zf.namelist()
                assert "engine/pr02_llm_batcher/starter.py" in wheel_names
                assert "engine/pr03_checkpoint_fanout/starter.py" in wheel_names
                assert not [n for n in wheel_names if any(tok in n for tok in ("pr04_", "pr05_", "pr06_", "pr08_"))]

            with tarfile.open(sdist_path, "r:gz") as tf:
                sdist_names = tf.getnames()
                assert "proofrig-0.1.0/engine/pr02_llm_batcher/starter.py" in sdist_names
                assert "proofrig-0.1.0/engine/pr03_checkpoint_fanout/starter.py" in sdist_names
                assert not [n for n in sdist_names if any(tok in n for tok in ("pr04_", "pr05_", "pr06_", "pr08_"))]

    def test_distribution_scripts_executable_and_valid_bash(self) -> None:
        scripts = (
            REPO_ROOT / "scripts" / "build-release",
            REPO_ROOT / "scripts" / "build-grader-image",
            REPO_ROOT / "scripts" / "check-web-deploy",
        )
        for script in scripts:
            assert script.is_file(), f"Missing script: {script}"
            mode = stat.S_IMODE(script.stat().st_mode)
            assert mode & 0o755 == 0o755, f"Expected executable 0755 permissions on {script}, got {oct(mode)}"

        proc = subprocess.run(
            ["bash", "-n", *(str(script) for script in scripts)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"bash -n failed:\n{proc.stderr}"

    def test_grader_containerfile_hardening(self) -> None:
        containerfile = REPO_ROOT / "packaging" / "grader.Containerfile"
        assert containerfile.is_file()
        content = containerfile.read_text(encoding="utf-8")

        assert "ARG BASE_IMAGE=docker.io/library/python:3.14-slim" in content
        assert "FROM ${BASE_IMAGE}" in content
        assert "PYTHONDONTWRITEBYTECODE=1" in content
        assert "HOME=/tmp" in content
        assert "TMPDIR=/tmp" in content
        assert "chmod 1777 /tmp" in content
        assert "WORKDIR /work" in content

        for label in (
            "org.opencontainers.image.title=",
            "org.opencontainers.image.description=",
            "org.opencontainers.image.source=",
            "org.opencontainers.image.version=",
            "org.opencontainers.image.revision=",
        ):
            assert label in content

        user_lines = [line.strip() for line in content.splitlines() if line.strip().startswith("USER ")]
        assert user_lines, "Containerfile must declare a non-root USER instruction"
        assert user_lines[-1] == "USER proofrig"

    def test_web_wrangler_and_cloudflare_config_parity_and_fonts(self) -> None:
        web_dir = REPO_ROOT / "apps" / "web"
        wrangler = json.loads(_strip_jsonc((web_dir / "wrangler.jsonc").read_text(encoding="utf-8")))
        cf_config = _parse_cloudflare_config_ts(web_dir / "cloudflare.config.ts")
        worker = cf_config["worker"]

        assert wrangler["name"] == worker["name"]
        assert wrangler["compatibility_date"] == worker["compatibilityDate"]
        assert wrangler["compatibility_flags"] == worker["compatibilityFlags"]
        assert wrangler["main"] == worker["entrypoint"]
        assert wrangler["observability"]["enabled"] == worker["observability"]["enabled"]

        fonts_dir = web_dir / "public" / "fonts"
        for font_name in ("sans.woff2", "paper.woff2", "OFL-instrument-sans.txt", "OFL-paper-mono.txt"):
            font_path = fonts_dir / font_name
            assert font_path.is_file(), f"Missing self-hosted font asset: {font_path}"
            assert font_path.stat().st_size > 0, f"Empty self-hosted font asset: {font_path}"

    def test_parse_cloudflare_config_ts_handles_single_line_nested_settings(self) -> None:
        sample = """\
import type { CloudflareConfig } from "cf/config";

// Single-line nested objects, trailing commas, and string colons/commas.
export default {
  worker: {
    name: "proofrig-web-local",
    compatibilityDate: "2026-12-16",
    compatibilityFlags: ["nodejs_compat"],
    entrypoint: "@tanstack/react-start/server-entry",
    env: {
      PROOFRIG_GRADER_URL: { type: "secret" }, "QUOTED_KEY": { type: "plain", value: "http://127.0.0.1:8787, fake: 1" }
    },
    observability: { enabled: false, headSamplingRate: 1, }, /* inline comment */
    routes: [{ pattern: "https://example.invalid/*", zoneName: "example.invalid" }],
  },
} satisfies CloudflareConfig;
"""
        compact_one_line = (
            'import type { CloudflareConfig } from "cf/config";\n'
            'export default {worker:{name:"compact",observability:{enabled:true},'
            'env:{API:{type:"secret"}}}} satisfies CloudflareConfig;\n'
        )
        with tempfile.TemporaryDirectory(prefix="proofrig-cf-cfg-") as tmp:
            cfg_a = Path(tmp) / "cloudflare.config.ts"
            cfg_a.write_text(sample, encoding="utf-8")
            parsed_a = _parse_cloudflare_config_ts(cfg_a)
            assert parsed_a["worker"]["env"]["PROOFRIG_GRADER_URL"] == {"type": "secret"}
            assert parsed_a["worker"]["env"]["QUOTED_KEY"] == {
                "type": "plain",
                "value": "http://127.0.0.1:8787, fake: 1",
            }
            assert parsed_a["worker"]["observability"] == {"enabled": False, "headSamplingRate": 1}
            assert parsed_a["worker"]["routes"] == [
                {"pattern": "https://example.invalid/*", "zoneName": "example.invalid"}
            ]

            cfg_b = Path(tmp) / "compact.config.ts"
            cfg_b.write_text(compact_one_line, encoding="utf-8")
            parsed_b = _parse_cloudflare_config_ts(cfg_b)
            assert parsed_b == {
                "worker": {
                    "name": "compact",
                    "observability": {"enabled": True},
                    "env": {"API": {"type": "secret"}},
                }
            }

    def test_release_workflow_permissions_triggers_and_gates(self) -> None:
        workflow_path = REPO_ROOT / ".github" / "workflows" / "release.yml"
        assert workflow_path.is_file()
        workflow = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
        assert isinstance(workflow, dict)

        # PyYAML 1.1 interprets unquoted `on:` as boolean True.
        triggers = workflow.get("on") if "on" in workflow else workflow.get(True)
        assert isinstance(triggers, dict)
        assert "v*" in triggers["push"]["tags"]
        assert "version" in triggers["workflow_dispatch"]["inputs"]
        assert workflow.get("permissions") == {"contents": "read"}

        jobs = workflow["jobs"]
        assert {"verify", "publish", "publish-grader-image"}.issubset(jobs)

        verify_job = jobs["verify"]
        assert verify_job.get("permissions") == {"contents": "read"}
        verify_runs = "\n".join(str(step.get("run", "")) for step in verify_job["steps"])
        for needle in (
            "./scripts/check",
            "./scripts/build-release",
            "--verify-reproducible",
            "./scripts/build-grader-image",
            "./scripts/check-web-deploy",
        ):
            assert needle in verify_runs

        expected_tag_gate = "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')"

        publish_job = jobs["publish"]
        assert publish_job.get("needs") == "verify"
        assert publish_job.get("if") == expected_tag_gate
        assert publish_job.get("permissions") == {"contents": "write"}
        publish_runs = "\n".join(str(step.get("run", "")) for step in publish_job["steps"])
        for needle in ("gh release create", "SHA256SUMS.txt", "release-manifest.json", "*.whl", "*.tar.gz"):
            assert needle in publish_runs

        grader_job = jobs["publish-grader-image"]
        assert grader_job.get("needs") == "verify"
        assert grader_job.get("if") == expected_tag_gate
        assert grader_job["permissions"].get("packages") == "write"
        grader_runs = "\n".join(str(step.get("run", "")) for step in grader_job["steps"])
        for needle in ("ghcr.io/mattpjohnston/proofrig-grader", "./scripts/build-grader-image", "RepoDigests"):
            assert needle in grader_runs

    def test_build_release_deterministic_artifacts_and_checksums(self) -> None:
        script = REPO_ROOT / "scripts" / "build-release"
        env = {
            **os.environ,
            "SOURCE_DATE_EPOCH": "1700000000",
            "PROOFRIG_COMMIT_SHA": "0123456789abcdef0123456789abcdef01234567",
        }
        with tempfile.TemporaryDirectory(prefix="proofrig-dist-test-") as tmp:
            tmp_path = Path(tmp)
            out_a = tmp_path / "dist-a"
            out_b = tmp_path / "dist-b"

            for out_dir in (out_a, out_b):
                proc = subprocess.run(
                    [str(script), "--out-dir", str(out_dir)],
                    cwd=REPO_ROOT,
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert proc.returncode == 0, f"build-release failed:\n{proc.stdout}\n{proc.stderr}"

            sums_a = (out_a / "SHA256SUMS.txt").read_text(encoding="utf-8")
            assert sums_a == (out_b / "SHA256SUMS.txt").read_text(encoding="utf-8")

            manifest_raw_a = (out_a / "release-manifest.json").read_text(encoding="utf-8")
            assert manifest_raw_a == (out_b / "release-manifest.json").read_text(encoding="utf-8")

            lines = [line for line in sums_a.splitlines() if line.strip()]
            assert len(lines) == 2
            parsed_names: list[str] = []
            for line in lines:
                digest, filename = line.split("  ", maxsplit=1)
                parsed_names.append(filename)
                artifact_path = out_a / filename
                assert artifact_path.is_file()
                assert _sha256_file(artifact_path) == digest
            assert parsed_names == sorted(parsed_names)

            manifest = json.loads(manifest_raw_a)
            assert manifest["schema"] == "proofrig-release-manifest/v1"
            assert manifest["package"] == "proofrig"
            assert manifest["version"] == "0.1.0"
            assert manifest["tag"] == "v0.1.0"
            assert manifest["commit"] == "0123456789abcdef0123456789abcdef01234567"
            assert manifest["source_date_epoch"] == 1700000000
            assert manifest["requires_python"] == ">=3.14"
            assert manifest["scripts"] == {
                "proofrig": "engine.cli:main",
                "proofrig-oap-scorer": "engine.oap_scorer:main",
            }
            assert [item["filename"] for item in manifest["artifacts"]] == parsed_names
            for item in manifest["artifacts"]:
                artifact_path = out_a / item["filename"]
                assert item["sha256"] == _sha256_file(artifact_path)
                assert item["size_bytes"] == artifact_path.stat().st_size

            _verify_archive_contents(
                out_a / "proofrig-0.1.0-py3-none-any.whl",
                out_a / "proofrig-0.1.0.tar.gz",
                "0.1.0",
            )

    def test_build_release_version_override_and_rejection(self) -> None:
        script = REPO_ROOT / "scripts" / "build-release"
        pyproject_before = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory(prefix="proofrig-ver-test-") as tmp:
            out_dir = Path(tmp) / "dist"
            proc = subprocess.run(
                [str(script), "--version", "v0.2.0rc1", "--out-dir", str(out_dir)],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"build-release --version failed:\n{proc.stdout}\n{proc.stderr}"
            _verify_archive_contents(
                out_dir / "proofrig-0.2.0rc1-py3-none-any.whl",
                out_dir / "proofrig-0.2.0rc1.tar.gz",
                "0.2.0rc1",
            )
            manifest = json.loads((out_dir / "release-manifest.json").read_text(encoding="utf-8"))
            assert manifest["version"] == "0.2.0rc1"
            assert manifest["tag"] == "v0.2.0rc1"

            bad = subprocess.run(
                [str(script), "--version", "../bad", "--out-dir", str(Path(tmp) / "bad")],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert bad.returncode != 0

        assert (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8") == pyproject_before

    def test_build_release_preserves_out_dir_and_tracks_dirty_state(self) -> None:
        script = REPO_ROOT / "scripts" / "build-release"
        status_proc = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "status", "--porcelain"],
            capture_output=True,
            text=True,
            check=True,
        )
        expected_dirty = bool(status_proc.stdout.strip())
        with tempfile.TemporaryDirectory(prefix="proofrig-outdir-keep-") as tmp:
            out_dir = Path(tmp) / "existing"
            out_dir.mkdir()
            sentinel = out_dir / "keep-me.txt"
            sentinel.write_text("do not delete\n", encoding="utf-8")
            other_whl = out_dir / "otherpkg-1.0.0-py3-none-any.whl"
            other_whl.write_bytes(b"other-wheel")
            other_tar = out_dir / "otherpkg-1.0.0.tar.gz"
            other_tar.write_bytes(b"other-tarball")
            proc = subprocess.run(
                [str(script), "--out-dir", str(out_dir)],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            assert proc.returncode == 0, f"build-release failed:\n{proc.stdout}\n{proc.stderr}"
            assert sentinel.is_file()
            assert sentinel.read_text(encoding="utf-8") == "do not delete\n"
            assert other_whl.read_bytes() == b"other-wheel"
            assert other_tar.read_bytes() == b"other-tarball"
            manifest = json.loads((out_dir / "release-manifest.json").read_text(encoding="utf-8"))
            assert str(manifest["commit"]).endswith("-dirty") is expected_dirty
            with zipfile.ZipFile(out_dir / "proofrig-0.1.0-py3-none-any.whl") as zf:
                names = zf.namelist()
                if (REPO_ROOT / "docs" / "venture" / "research-release-1-report-template.md").is_file():
                    assert "engine/_release_data/research-release-1-report-template.md" in names
                assert "engine/_build_info.py" in names

    def test_build_release_rejects_private_scenario_leak(self) -> None:
        source_script = REPO_ROOT / "scripts" / "build-release"
        cases = (
            ("wheel", "engine/pr04_secret/leak.py", "", "forbidden path leaked into wheel"),
            ("guest", "engine/sandbox/guest_pr05_runner.py", "", "forbidden path leaked into wheel"),
            (
                "sdist",
                "engine/pr04_secret/leak.py",
                'exclude = ["engine/pr04_secret/**"]\n',
                "forbidden path leaked into sdist",
            ),
        )
        for label, leaked_rel, wheel_exclude, expected_err in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory(prefix=f"proofrig-leak-{label}-") as tmp:
                fake_repo = Path(tmp) / "repo"
                (fake_repo / "scripts").mkdir(parents=True)
                (fake_repo / "engine" / "sandbox").mkdir(parents=True)
                target_script = fake_repo / "scripts" / "build-release"
                shutil.copy2(source_script, target_script)
                (fake_repo / "README.md").write_text("demo\n", encoding="utf-8")
                (fake_repo / "engine" / "__init__.py").write_text("", encoding="utf-8")
                (fake_repo / "engine" / "cli.py").write_text("def main(): return 0\n", encoding="utf-8")
                leaked_file = fake_repo / leaked_rel
                leaked_file.parent.mkdir(parents=True, exist_ok=True)
                leaked_file.write_text("SECRET = True\n", encoding="utf-8")
                if leaked_rel.startswith("engine/pr04_"):
                    (leaked_file.parent / "__init__.py").write_text("", encoding="utf-8")
                (fake_repo / "pyproject.toml").write_text(
                    '[build-system]\nrequires = ["hatchling"]\nbuild-backend = "hatchling.build"\n\n'
                    '[project]\nname = "proofrig"\nversion = "0.1.0"\nrequires-python = ">=3.14"\n\n'
                    '[project.scripts]\nproofrig = "engine.cli:main"\n\n'
                    '[tool.hatch.build.targets.wheel]\npackages = ["engine"]\n' + wheel_exclude,
                    encoding="utf-8",
                )
                env = os.environ.copy()
                env["SOURCE_DATE_EPOCH"] = "1700000000"
                proc = subprocess.run(
                    [str(target_script), "--out-dir", str(Path(tmp) / "dist")],
                    cwd=fake_repo,
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert proc.returncode != 0, f"expected failure for {label}, got 0"
                assert expected_err in proc.stderr, proc.stderr

    def test_distribution_docs_cover_channels(self) -> None:
        doc = (REPO_ROOT / "docs" / "DISTRIBUTION.md").read_text(encoding="utf-8")
        for needle in (
            "uv tool install",
            "SHA256SUMS.txt",
            "release-manifest.json",
            "scripts/build-release",
            "scripts/build-grader-image",
            "ghcr.io/mattpjohnston/proofrig-grader",
            "scripts/check-web-deploy",
            "cf deploy --dry-run --prebuilt",
            ".github/workflows/release.yml",
        ):
            assert needle in doc
        for forbidden in ("poteto-mode", "pstack", "private.md"):
            assert forbidden not in doc


if __name__ == "__main__":
    unittest.main()
