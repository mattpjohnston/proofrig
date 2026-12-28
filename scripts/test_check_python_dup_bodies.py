"""Unit and CLI contract tests for scripts/check_python_dup_bodies.py."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts import check_python_dup_bodies as checker

_SCRIPT_PATH = Path(__file__).resolve().with_name("check_python_dup_bodies.py")

_SAMPLE_BODY_A = '''
def compute_score(records: list[dict[str, int]], factor: int) -> int:
    """Compute a weighted score over non-negative records."""
    total = 0
    for item in records:
        value = item.get("value", 0)
        if value > 0:
            total += value * factor
    return total
'''

_SAMPLE_BODY_RENAMED = """
def calculate_metric(rows, scale):
    acc = 0
    for entry in rows:
        amount = entry.get("value", 0)
        if amount > 0:
            acc += amount * scale
    return acc
"""

_SAMPLE_BODY_DIFFERENT_CALL = """
def compute_other(records: list[dict[str, int]], factor: int) -> int:
    total = 0
    for item in records:
        value = item.pop("value", 0)
        if value > 0:
            total += value * factor
    return total
"""


def _write_repo_file(root: Path, rel_path: str, content: str) -> Path:
    dest = root / rel_path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(content.lstrip("\n"), encoding="utf-8")
    return dest


class DuplicateBodyCheckerTests(unittest.TestCase):
    def _make_repo(self) -> tuple[tempfile.TemporaryDirectory[str], Path, Path]:
        tmp = tempfile.TemporaryDirectory(prefix="proofrig-dup-body-test-")
        root = Path(tmp.name)
        baseline = root / "scripts" / "python-dup-bodies-baseline.txt"
        baseline.parent.mkdir(parents=True, exist_ok=True)
        baseline.write_text("# shrink-only baseline\n", encoding="utf-8")
        return tmp, root, baseline

    def _run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(_SCRIPT_PATH), *args],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_clean_tree_passes(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_DIFFERENT_CALL)

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))

        assert proc.returncode == 0, proc.stderr
        assert "PASS:" in proc.stdout
        assert "0 unbaselined duplicates (0 baselined, 0 stale)" in proc.stdout
        assert proc.stderr == ""

    def test_identical_cross_file_copy_fails_with_first_copy_and_guidance(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/alpha.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/beta.py", _SAMPLE_BODY_A)

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))

        assert proc.returncode == 1
        assert proc.stdout == ""
        assert "FAIL: pkg/beta.py:1 compute_score duplicates pkg/alpha.py:1 compute_score" in proc.stderr
        assert "Import the existing function from its owning module or extract a shared helper." in proc.stderr

    def test_renamed_params_locals_comprehensions_except_and_lambda_still_fail(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/one.py",
            '''
def extract_items(payload, limit):
    """Original docstring that should be ignored."""
    x = [x.strip() for x in payload if x]
    mapper = lambda k: k.lower()
    try:
        cleaned = [mapper(item) for item in x[:limit]]
    except ValueError as exc:
        return [str(exc)]
    return cleaned
''',
        )
        _write_repo_file(
            root,
            "pkg/two.py",
            """
def parse_entries(raw_data, max_count):
    vals = [entry.strip() for entry in raw_data if entry]
    normalise = lambda token: token.lower()
    try:
        out = [normalise(elem) for elem in vals[:max_count]]
    except ValueError as err:
        return [str(err)]
    return out
""",
        )

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))

        assert proc.returncode == 1
        assert "FAIL: pkg/two.py:1 parse_entries duplicates pkg/one.py:1 extract_items" in proc.stderr

    def test_swapped_parameter_order_does_not_collide(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def ratio(num: int, den: int) -> float:
    first = num + 1
    second = den + 2
    if second == 0:
        return 0.0
    delta = first - second
    return delta / second
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def ratio_swapped(den: int, num: int) -> float:
    first = num + 1
    second = den + 2
    if second == 0:
        return 0.0
    delta = first - second
    return delta / second
""",
        )

        report = checker.check_repository(root, baseline)
        assert report.passed

    def test_same_file_duplicate_is_not_flagged(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/single.py", _SAMPLE_BODY_A + "\n\n" + _SAMPLE_BODY_RENAMED)

        report = checker.check_repository(root, baseline)
        assert report.passed

    def test_async_duplicates_fail_and_do_not_collide_with_sync(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/async_a.py",
            """
async def fetch_all(client, urls):
    results = []
    for url in urls:
        resp = await client.get(url)
        if resp is not None:
            results.append(resp)
    return results
""",
        )
        _write_repo_file(
            root,
            "pkg/async_b.py",
            """
async def pull_all(http_client, targets):
    collected = []
    for target in targets:
        reply = await http_client.get(target)
        if reply is not None:
            collected.append(reply)
    return collected
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1
        assert report.unbaselined[0].duplicate.qualname == "pull_all"
        assert report.unbaselined[0].first_copy.qualname == "fetch_all"

        tmp2, root2, baseline2 = self._make_repo()
        self.addCleanup(tmp2.cleanup)
        _write_repo_file(root2, "pkg/sync_a.py", _SAMPLE_BODY_A)
        _write_repo_file(
            root2, "pkg/async_b.py", _SAMPLE_BODY_A.replace("def compute_score", "async def compute_score")
        )
        report2 = checker.check_repository(root2, baseline2)
        assert report2.passed

    def test_nested_nonlocal_and_match_bindings_alpha_normalise(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/match_a.py",
            """
def classify(event):
    count = 0

    def bump(step):
        nonlocal count
        count += step
        return count

    match event:
        case {"kind": name, **rest}:
            return bump(len(rest)), name
        case [head, *tail]:
            return bump(len(tail)), head
        case _:
            return bump(0), None
""",
        )
        _write_repo_file(
            root,
            "pkg/match_b.py",
            """
def categorise(payload):
    total = 0

    def advance(delta):
        nonlocal total
        total += delta
        return total

    match payload:
        case {"kind": label, **extra}:
            return advance(len(extra)), label
        case [first, *remaining]:
            return advance(len(remaining)), first
        case _:
            return advance(0), None
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1
        assert report.unbaselined[0].duplicate.qualname == "categorise"
        assert report.unbaselined[0].first_copy.qualname == "classify"

    def test_deleting_first_copy_in_three_file_group_marks_baseline_stale(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        file_a = _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_RENAMED)
        _write_repo_file(root, "pkg/c.py", _SAMPLE_BODY_A)

        initial = checker.check_repository(root, baseline)
        assert len(initial.unbaselined) == 2
        baseline.write_text(
            "\n".join(v.key.format() for v in initial.unbaselined) + "\n",
            encoding="utf-8",
        )
        assert checker.check_repository(root, baseline).passed

        file_a.unlink()
        after_delete = checker.check_repository(root, baseline)
        assert not after_delete.passed
        assert len(after_delete.unbaselined) == 0
        assert len(after_delete.stale_baseline) == 1
        assert after_delete.stale_baseline[0].rel_path == "pkg/b.py"

    def test_short_functions_and_multiline_stubs_are_excluded(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        short_and_stub = '''
def five_lines(items):
    """Docstring line 1.
    Docstring line 2.
    Docstring line 3.
    Docstring line 4.
    """
    # Comment line 1
    # Comment line 2
    total = 0

    for item in items:
        if item > 0:
            total += item
    return total


def multiline_stub(arg_one, arg_two):
    raise NotImplementedError(
        "line 1 "
        "line 2 "
        "line 3 "
        "line 4 "
        "line 5 "
        f"{arg_one}:{arg_two}"
    )
'''
        _write_repo_file(root, "pkg/a.py", short_and_stub)
        _write_repo_file(root, "pkg/b.py", short_and_stub)

        report = checker.check_repository(root, baseline)
        assert report.passed
        assert report.functions_checked == 0

    def test_skipped_directories_are_ignored(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        for skipped in (".venv", "__pycache__", "node_modules", "dist", "build", ".ruff_cache"):
            _write_repo_file(root, f"{skipped}/copy.py", _SAMPLE_BODY_A)

        report = checker.check_repository(root, baseline)
        assert report.passed
        assert report.files_scanned == 1

    def test_baselined_duplicate_passes_and_third_copy_fails(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_RENAMED)

        initial = checker.check_repository(root, baseline)
        assert len(initial.unbaselined) == 1
        entry = initial.unbaselined[0].key.format()
        baseline.write_text(f"# shrink-only baseline\n{entry}\n", encoding="utf-8")

        passing = checker.check_repository(root, baseline)
        assert passing.passed
        assert passing.baselined_count == 1

        _write_repo_file(root, "pkg/b.py", "\n\n\n" + _SAMPLE_BODY_RENAMED)
        shifted = checker.check_repository(root, baseline)
        assert shifted.passed

        _write_repo_file(root, "pkg/c.py", _SAMPLE_BODY_A)
        regressed = checker.check_repository(root, baseline)
        assert not regressed.passed
        assert len(regressed.unbaselined) == 1
        assert regressed.unbaselined[0].duplicate.rel_path == "pkg/c.py"

    def test_stale_baseline_entry_fails_with_delete_guidance(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        baseline.write_text("0123456789abcdef pkg/b.py::old_copy\n", encoding="utf-8")

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))

        assert proc.returncode == 1
        assert "STALE BASELINE: 0123456789abcdef pkg/b.py::old_copy" in proc.stderr
        assert f"Delete this line from {baseline}." in proc.stderr

    def test_missing_unreadable_malformed_and_duplicate_baseline_fail_loudly(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)

        missing = root / "scripts" / "does-not-exist.txt"
        proc_missing = self._run_cli("--root", str(root), "--baseline", str(missing))
        assert proc_missing.returncode == 2
        assert "ERROR: Baseline file is missing" in proc_missing.stderr

        proc_dir = self._run_cli("--root", str(root), "--baseline", str(root))
        assert proc_dir.returncode == 2
        assert "ERROR: Baseline path is not a regular file" in proc_dir.stderr

        bad_utf8 = root / "scripts" / "bad-utf8.txt"
        bad_utf8.write_bytes(b"\xff\xfe\xfd")
        proc_utf8 = self._run_cli("--root", str(root), "--baseline", str(bad_utf8))
        assert proc_utf8.returncode == 2
        assert "ERROR: Baseline file is unreadable" in proc_utf8.stderr

        malformed_cases = (
            "not-a-valid-line\n",
            "0123456789ABCDEF pkg/b.py::fn\n",
            "0123456789abcdef /abs/path.py::fn\n",
            "0123456789abcdef ../escape.py::fn\n",
            "0123456789abcdef pkg/not_py.txt::fn\n",
            "0123456789abcdef pkg/b.py::123bad\n",
        )
        for line in malformed_cases:
            baseline.write_text(line, encoding="utf-8")
            proc_bad = self._run_cli("--root", str(root), "--baseline", str(baseline))
            assert proc_bad.returncode == 2, f"Expected exit 2 for {line!r}"
            assert "ERROR: Malformed baseline entry" in proc_bad.stderr

        dup_line = "0123456789abcdef pkg/b.py::fn\n"
        baseline.write_text(dup_line + dup_line, encoding="utf-8")
        proc_dup = self._run_cli("--root", str(root), "--baseline", str(baseline))
        assert proc_dup.returncode == 2
        assert "ERROR: Duplicate baseline entry" in proc_dup.stderr

    def test_unparseable_python_file_fails_loudly(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/broken.py", "def broken(:\n    pass\n")

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))

        assert proc.returncode == 2
        assert "ERROR: Cannot parse pkg/broken.py" in proc.stderr

    def test_cli_refuses_auto_update_flags(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        proc = self._run_cli("--root", str(root), "--baseline", str(baseline), "--update-baseline")
        assert proc.returncode == 2

    def _init_git_repo(self, root: Path) -> None:
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "Test Author",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test Author",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        }
        for cmd in (
            ["git", "init", "-b", "main"],
            ["git", "config", "user.name", "Test Author"],
            ["git", "config", "user.email", "test@example.com"],
        ):
            proc = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            assert proc.returncode == 0, proc.stderr

    def _git_commit_all(self, root: Path, message: str) -> None:
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "Test Author",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test Author",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        }
        for cmd in (["git", "add", "-A"], ["git", "commit", "-m", message]):
            proc = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            assert proc.returncode == 0, proc.stderr

    def test_functions_inside_compound_statements_are_detected(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
import contextlib
import sys

if sys.platform != "win32":
    def guarded_if(records, factor):
        total = 0
        for item in records:
            value = item.get("value", 0)
            if value > 0:
                total += value * factor
        return total

try:
    def guarded_try(records, factor):
        total = 1
        for item in records:
            value = item.get("value", 0)
            if value > 1:
                total += value * factor
        return total
except RuntimeError:
    pass

with contextlib.nullcontext():
    def guarded_with(records, factor):
        total = 2
        for item in records:
            value = item.get("value", 0)
            if value > 2:
                total += value * factor
        return total
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def copy_if(rows, scale):
    acc = 0
    for entry in rows:
        amount = entry.get("value", 0)
        if amount > 0:
            acc += amount * scale
    return acc

def copy_try(rows, scale):
    acc = 1
    for entry in rows:
        amount = entry.get("value", 0)
        if amount > 1:
            acc += amount * scale
    return acc

def copy_with(rows, scale):
    acc = 2
    for entry in rows:
        amount = entry.get("value", 0)
        if amount > 2:
            acc += amount * scale
    return acc
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        flagged = {(v.duplicate.rel_path, v.duplicate.qualname) for v in report.unbaselined}
        assert flagged == {
            ("pkg/b.py", "copy_if"),
            ("pkg/b.py", "copy_try"),
            ("pkg/b.py", "copy_with"),
        }

    def test_single_baseline_entry_cannot_waive_two_copies_with_same_key(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_A + "\n\n" + _SAMPLE_BODY_A)

        initial = checker.check_repository(root, baseline)
        assert len(initial.unbaselined) == 2
        baseline.write_text(initial.unbaselined[0].key.format() + "\n", encoding="utf-8")

        after = checker.check_repository(root, baseline)
        assert not after.passed
        assert len(after.unbaselined) == 1
        assert after.baselined_count == 1

    def test_base_ref_allows_bootstrap_and_rejects_added_or_replaced_entries(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        self._init_git_repo(root)
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_RENAMED)
        baseline.unlink()
        self._git_commit_all(root, "initial without baseline")

        initial_baseline = root / "scripts" / "python-dup-bodies-baseline.txt"
        initial_baseline.write_text("# bootstrap\n", encoding="utf-8")
        probe = checker.check_repository(root, initial_baseline)
        assert len(probe.unbaselined) == 1
        entry_one = probe.unbaselined[0].key.format()
        initial_baseline.write_text(f"{entry_one}\n", encoding="utf-8")

        proc_bootstrap = self._run_cli("--root", str(root), "--baseline", str(initial_baseline), "--base-ref", "main")
        assert proc_bootstrap.returncode == 0, proc_bootstrap.stderr

        self._git_commit_all(root, "land initial baseline")

        _write_repo_file(root, "pkg/c.py", _SAMPLE_BODY_A)
        probe_two = checker.check_repository(root, initial_baseline)
        assert len(probe_two.unbaselined) == 1
        entry_two = probe_two.unbaselined[0].key.format()

        initial_baseline.write_text(f"{entry_one}\n{entry_two}\n", encoding="utf-8")
        proc_added = self._run_cli("--root", str(root), "--baseline", str(initial_baseline), "--base-ref", "main")
        assert proc_added.returncode == 1
        assert "BASELINE GROWTH:" in proc_added.stderr
        assert entry_two in proc_added.stderr

        (root / "pkg/b.py").unlink()
        initial_baseline.write_text(f"{entry_two}\n", encoding="utf-8")
        proc_replaced = self._run_cli("--root", str(root), "--baseline", str(initial_baseline), "--base-ref", "main")
        assert proc_replaced.returncode == 1
        assert "BASELINE GROWTH:" in proc_replaced.stderr
        assert entry_two in proc_replaced.stderr

        (root / "pkg/c.py").unlink()
        initial_baseline.write_text("# empty after shrink\n", encoding="utf-8")
        proc_shrunk = self._run_cli("--root", str(root), "--baseline", str(initial_baseline), "--base-ref", "main")
        assert proc_shrunk.returncode == 0, proc_shrunk.stderr

        proc_bad_ref = self._run_cli(
            "--root", str(root), "--baseline", str(initial_baseline), "--base-ref", "refs/heads/does-not-exist"
        )
        assert proc_bad_ref.returncode == 2
        assert "ERROR:" in proc_bad_ref.stderr

    def test_discovery_includes_shebang_scripts_and_excludes_vendored_and_gitignored(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        self._init_git_repo(root)
        _write_repo_file(root, ".gitignore", "ignored_dir/\n")
        _write_repo_file(root, "pkg/a.py", _SAMPLE_BODY_A)
        verify_script = _write_repo_file(
            root,
            ".agents/skills/verify-proofrig/scripts/verify-proofrig",
            "#!/usr/bin/env python3\n" + _SAMPLE_BODY_A,
        )
        verify_script.chmod(verify_script.stat().st_mode | stat.S_IXUSR)
        _write_repo_file(root, ".agents/skills/third-party/helper.py", _SAMPLE_BODY_A)
        _write_repo_file(root, ".cursor/skills/vendored/helper.py", _SAMPLE_BODY_A)
        _write_repo_file(root, "ignored_dir/copy.py", _SAMPLE_BODY_A)
        shell_script = _write_repo_file(root, "scripts/not-python", "#!/usr/bin/env bash\necho hi\n")
        shell_script.chmod(shell_script.stat().st_mode | stat.S_IXUSR)

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert report.files_scanned == 2
        assert len(report.unbaselined) == 1
        pair = {report.unbaselined[0].first_copy.rel_path, report.unbaselined[0].duplicate.rel_path}
        assert pair == {".agents/skills/verify-proofrig/scripts/verify-proofrig", "pkg/a.py"}

        entry = report.unbaselined[0].key.format()
        baseline.write_text(f"{entry}\n", encoding="utf-8")
        assert checker.check_repository(root, baseline).passed

    def test_local_type_annotations_and_bare_declarations_are_normalised(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def annotated_sum(records: list[dict[str, int]], factor: int) -> int:
    err: str | None
    total: int = 0
    for item in records:
        value: int = item.get("value", 0)
        if value > 0:
            total += value * factor
    return total
""",
        )
        _write_repo_file(root, "pkg/b.py", _SAMPLE_BODY_RENAMED)

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1

    def test_nested_class_preserves_attributes_methods_and_outer_closure(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def build_box(status, flag):
    class Box:
        status = 200
        copied = status
        if flag:
            def read_outer(self):
                return status
        def read_attr(self):
            return self.copied
    return Box
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def make_box(code, enabled):
    class Container:
        status = 200
        copied = status
        if enabled:
            def read_outer(self):
                return code
        def read_attr(self):
            return self.copied
    return Container
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        flagged = {(v.duplicate.rel_path, v.duplicate.qualname) for v in report.unbaselined}
        assert ("pkg/b.py", "make_box") in flagged

        tmp2, root2, baseline2 = self._make_repo()
        self.addCleanup(tmp2.cleanup)
        _write_repo_file(
            root2,
            "pkg/a.py",
            """
def build_box(status, flag):
    class Box:
        status = 200
        copied = status
        if flag:
            def read_outer(self):
                return status
        def read_attr(self):
            return self.copied
    return Box
""",
        )
        _write_repo_file(
            root2,
            "pkg/b.py",
            """
def make_box(code, enabled):
    class Container:
        other_attr = 200
        copied = other_attr
        if enabled:
            def read_outer(self):
                return code
        def read_attr(self):
            return self.copied
    return Container
""",
        )
        report2 = checker.check_repository(root2, baseline2)
        assert report2.passed

    def test_nested_function_global_and_unaliased_import_do_not_inherit_outer_mapping(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
GLOBAL_COUNT = 0

def outer(os, counter):
    def inner(path):
        global GLOBAL_COUNT
        import os.path
        from pathlib import Path
        GLOBAL_COUNT += 1
        return os.path.exists(path), Path(path).name
    return inner(os), counter
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
GLOBAL_COUNT = 0

def outer_renamed(raw_path, limit):
    def helper(target):
        global GLOBAL_COUNT
        import os.path
        from pathlib import Path
        GLOBAL_COUNT += 1
        return os.path.exists(target), Path(target).name
    return helper(raw_path), limit
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        flagged = {(v.duplicate.rel_path, v.duplicate.qualname) for v in report.unbaselined}
        assert ("pkg/b.py", "outer_renamed") in flagged

        tmp2, root2, baseline2 = self._make_repo()
        self.addCleanup(tmp2.cleanup)
        _write_repo_file(
            root2,
            "pkg/a.py",
            """
shared = 0

def outer(shared):
    def inner(step):
        global shared
        shared += step
        if shared > 10:
            shared = 10
        return shared
    return inner(1), shared
""",
        )
        _write_repo_file(
            root2,
            "pkg/b.py",
            """
shared = 0

def outer_copy(param):
    def inner_copy(delta):
        global shared
        shared += delta
        if shared > 10:
            shared = 10
        return shared
    return inner_copy(1), param
""",
        )
        report2 = checker.check_repository(root2, baseline2)
        assert not report2.passed
        flagged2 = {(v.duplicate.rel_path, v.duplicate.qualname) for v in report2.unbaselined}
        assert ("pkg/b.py", "outer_copy") in flagged2

    def test_lambda_walrus_local_is_alpha_normalised(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def filter_non_empty(lines):
    check = lambda s: (trimmed := s.strip()) and len(trimmed) > 2
    kept = []
    for line in lines:
        if check(line):
            kept.append(line)
    return kept
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def keep_long_rows(rows):
    pred = lambda text: (cleaned := text.strip()) and len(cleaned) > 2
    out = []
    for row in rows:
        if pred(row):
            out.append(row)
    return out
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1

    def test_rewrapping_multiline_call_does_not_evade_size_cutoff(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def process(records, factor):
    total = 0
    for item in records:
        value = item.get(
            "value",
            0,
        )
        if value > 0:
            total += value * factor
    return total
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def process_compact(rows, scale):
    acc = 0
    for entry in rows:
        amount = entry.get("value", 0)
        if amount > 0: acc += amount * scale
    return acc
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1

        tmp2, root2, baseline2 = self._make_repo()
        self.addCleanup(tmp2.cleanup)
        wrapped_single_call = """
def build_payload(a, b, c, d, e):
    return dict(
        first=a,
        second=b,
        third=c,
        fourth=d,
        fifth=e,
    )
"""
        _write_repo_file(root2, "pkg/a.py", wrapped_single_call)
        _write_repo_file(root2, "pkg/b.py", wrapped_single_call)
        report2 = checker.check_repository(root2, baseline2)
        assert report2.passed

    def test_latin1_coding_cookie_and_utf8_bom_files_parse_cleanly(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        latin1_path = root / "pkg" / "latin1_mod.py"
        latin1_path.parent.mkdir(parents=True, exist_ok=True)
        latin1_src = (
            "# -*- coding: latin-1 -*-\n"
            'LABEL = "café"\n'
            "def score_items(records, factor):\n"
            "    total = 0\n"
            "    for item in records:\n"
            '        value = item.get("value", 0)\n'
            "        if value > 0:\n"
            "            total += value * factor\n"
            "    return total\n"
        )
        latin1_path.write_bytes(latin1_src.encode("latin-1"))

        bom_path = root / "pkg" / "bom_mod.py"
        bom_path.write_bytes(b"\xef\xbb\xbf" + _SAMPLE_BODY_RENAMED.lstrip("\n").encode("utf-8"))

        proc = self._run_cli("--root", str(root), "--baseline", str(baseline))
        assert proc.returncode == 1, proc.stderr
        assert "FAIL: pkg/latin1_mod.py:3 score_items duplicates pkg/bom_mod.py:1 calculate_metric" in proc.stderr

    def test_top_level_recursive_self_calls_normalise_when_unshadowed(self) -> None:
        tmp, root, baseline = self._make_repo()
        self.addCleanup(tmp.cleanup)
        _write_repo_file(
            root,
            "pkg/a.py",
            """
def walk_tree(node, limit):
    if limit <= 0:
        return 0
    total = 1
    for child in node.children:
        total += walk_tree(child, limit - 1)
    return total
""",
        )
        _write_repo_file(
            root,
            "pkg/b.py",
            """
def count_nodes(item, depth):
    if depth <= 0:
        return 0
    acc = 1
    for sub in item.children:
        acc += count_nodes(sub, depth - 1)
    return acc
""",
        )

        report = checker.check_repository(root, baseline)
        assert not report.passed
        assert len(report.unbaselined) == 1

        tmp2, root2, baseline2 = self._make_repo()
        self.addCleanup(tmp2.cleanup)
        _write_repo_file(
            root2,
            "pkg/a.py",
            """
def shadow_fn(node, limit):
    global shadow_fn
    if limit <= 0:
        return 0
    total = 1
    for child in node.children:
        total += shadow_fn(child, limit - 1)
    return total
""",
        )
        _write_repo_file(
            root2,
            "pkg/b.py",
            """
def other_fn(item, depth):
    global other_fn
    if depth <= 0:
        return 0
    acc = 1
    for sub in item.children:
        acc += other_fn(sub, depth - 1)
    return acc
""",
        )
        report2 = checker.check_repository(root2, baseline2)
        assert report2.passed


if __name__ == "__main__":
    unittest.main()
