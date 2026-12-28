#!/usr/bin/env python3
"""Check for cross-file duplicate Python function bodies against a shrink-only baseline."""

from __future__ import annotations

import argparse
import ast
import copy
import hashlib
import os
import re
import sys
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

DEFAULT_MIN_BODY_LINES = 6
DEFAULT_BASELINE_REL = Path("scripts/python-dup-bodies-baseline.txt")
DEFAULT_SKIP_DIRS: frozenset[str] = frozenset(
    {
        ".git",
        ".venv",
        "venv",
        "__pycache__",
        "node_modules",
        "dist",
        "build",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
    }
)

_BASELINE_LINE_RE = re.compile(r"^([0-9a-f]{16}) ([^\s]+)::([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)$")
_FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef


class CheckConfigError(Exception):
    """Raised when configuration, baseline files, or source files cannot be validated."""


@dataclass(frozen=True, slots=True)
class BaselineKey:
    """Stable identifier for one baselined cross-file duplicate copy."""

    body_hash: str
    rel_path: str
    qualname: str

    def format(self) -> str:
        """Render this key in the canonical baseline line format."""
        return f"{self.body_hash} {self.rel_path}::{self.qualname}"


@dataclass(frozen=True, slots=True)
class FunctionRecord:
    """Normalised metadata for one inspected function or method."""

    rel_path: str
    lineno: int
    qualname: str
    body_lines: int
    body_hash: str


@dataclass(frozen=True, slots=True)
class DuplicateViolation:
    """One cross-file duplicate function referencing the first copy in canonical order."""

    duplicate: FunctionRecord
    first_copy: FunctionRecord

    @property
    def key(self) -> BaselineKey:
        """Return the baseline key matching this duplicate copy."""
        return BaselineKey(
            body_hash=self.duplicate.body_hash,
            rel_path=self.duplicate.rel_path,
            qualname=self.duplicate.qualname,
        )


@dataclass(frozen=True, slots=True)
class CheckReport:
    """Outcome of checking a repository against a shrink-only baseline."""

    files_scanned: int
    functions_checked: int
    unbaselined: tuple[DuplicateViolation, ...]
    stale_baseline: tuple[BaselineKey, ...]
    baselined_count: int

    @property
    def passed(self) -> bool:
        """Return True only when there are neither unbaselined duplicates nor stale entries."""
        return not self.unbaselined and not self.stale_baseline


class _NameCounter:
    def __init__(self) -> None:
        self._param = 0
        self._var = 0

    def next_param(self) -> str:
        name = f"$p{self._param}"
        self._param += 1
        return name

    def next_var(self) -> str:
        name = f"$v{self._var}"
        self._var += 1
        return name


def strip_docstring(body: Sequence[ast.stmt]) -> list[ast.stmt]:
    """Return body statements with a leading string-literal docstring removed."""
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        return list(body[1:])
    return list(body)


def _is_not_implemented_raise(stmt: ast.stmt) -> bool:
    if not isinstance(stmt, ast.Raise) or stmt.exc is None:
        return False
    exc = stmt.exc
    if isinstance(exc, ast.Name):
        return exc.id == "NotImplementedError"
    return isinstance(exc, ast.Call) and isinstance(exc.func, ast.Name) and exc.func.id == "NotImplementedError"


def is_trivial_stub(body: Sequence[ast.stmt]) -> bool:
    """Return True when the body contains only pass, ellipsis, or NotImplementedError raises."""
    if not body:
        return True
    for stmt in body:
        is_pass = isinstance(stmt, ast.Pass)
        is_ellipsis = (
            isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant) and stmt.value.value is Ellipsis
        )
        if not (is_pass or is_ellipsis or _is_not_implemented_raise(stmt)):
            return False
    return True


def count_body_lines(body: Sequence[ast.stmt], source_lines: Sequence[str]) -> int:
    """Count non-blank, non-comment source lines spanned by body statements."""
    if not body:
        return 0
    start_line = body[0].lineno
    end_line = max((stmt.end_lineno or stmt.lineno) for stmt in body)
    count = 0
    for lineno in range(start_line, end_line + 1):
        if 1 <= lineno <= len(source_lines):
            stripped = source_lines[lineno - 1].strip()
            if stripped and not stripped.startswith("#"):
                count += 1
    return count


def _iter_arg_nodes(args: ast.arguments) -> list[ast.arg]:
    ordered = [*args.posonlyargs, *args.args]
    if args.vararg is not None:
        ordered.append(args.vararg)
    ordered.extend(args.kwonlyargs)
    if args.kwarg is not None:
        ordered.append(args.kwarg)
    return ordered


def _collect_store_names_preorder(node: ast.AST, out: list[str]) -> None:
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
        out.append(node.id)
        return
    for child in ast.iter_child_nodes(node):
        _collect_store_names_preorder(child, out)


def _collect_walrus_targets(node: ast.AST, add: list[str], seen: set[str]) -> None:
    if isinstance(node, ast.NamedExpr) and isinstance(node.target, ast.Name) and node.target.id not in seen:
        seen.add(node.target.id)
        add.append(node.target.id)
    for child in ast.iter_child_nodes(node):
        if not isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            _collect_walrus_targets(child, add, seen)


def _collect_scope_locals(stmts: Sequence[ast.stmt]) -> list[str]:
    external_names: set[str] = set()
    bound: list[str] = []
    seen: set[str] = set()

    def record(name: str | None) -> None:
        if name is not None and name not in seen:
            seen.add(name)
            bound.append(name)

    def walk(node: ast.AST) -> None:
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            external_names.update(node.names)
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            record(node.name)
            return
        if isinstance(node, ast.Lambda):
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            _collect_walrus_targets(node, bound, seen)
            return
        if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            record(node.id)
        elif isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)):
            record(node.name)
        elif isinstance(node, ast.MatchMapping):
            record(node.rest)
        elif isinstance(node, ast.alias):
            record(node.asname)
        for child in ast.iter_child_nodes(node):
            walk(child)

    for stmt in stmts:
        walk(stmt)
    return [name for name in bound if name not in external_names]


def _rewrite_comprehension(
    node: ast.ListComp | ast.SetComp | ast.DictComp | ast.GeneratorExp,
    mapping: Mapping[str, str],
    counter: _NameCounter,
) -> None:
    inner_map = dict(mapping)
    comp_bound: set[str] = set()
    for gen in node.generators:
        _rewrite_node(gen.iter, inner_map, counter)
        target_names: list[str] = []
        _collect_store_names_preorder(gen.target, target_names)
        for name in target_names:
            if name not in comp_bound:
                comp_bound.add(name)
                inner_map[name] = counter.next_var()
        _rewrite_node(gen.target, inner_map, counter)
        for if_expr in gen.ifs:
            _rewrite_node(if_expr, inner_map, counter)
    if isinstance(node, ast.DictComp):
        _rewrite_node(node.key, inner_map, counter)
        _rewrite_node(node.value, inner_map, counter)
    else:
        _rewrite_node(node.elt, inner_map, counter)


def _rewrite_nested_function(
    node: _FunctionNode,
    mapping: Mapping[str, str],
    counter: _NameCounter,
    *,
    normalise_name: bool,
) -> None:
    for decorator in node.decorator_list:
        _rewrite_node(decorator, mapping, counter)
    for default in node.args.defaults:
        _rewrite_node(default, mapping, counter)
    for kw_default in node.args.kw_defaults:
        if kw_default is not None:
            _rewrite_node(kw_default, mapping, counter)

    if normalise_name and node.name in mapping:
        node.name = mapping[node.name]
    node.returns = None
    node.type_params = []

    inner_map = dict(mapping)
    param_names: set[str] = set()
    for arg in _iter_arg_nodes(node.args):
        arg.annotation = None
        param_names.add(arg.arg)
        replacement = counter.next_param()
        inner_map[arg.arg] = replacement
        arg.arg = replacement

    node.body = strip_docstring(node.body)
    for local_name in _collect_scope_locals(node.body):
        if local_name not in param_names:
            inner_map[local_name] = counter.next_var()
    for stmt in node.body:
        _rewrite_node(stmt, inner_map, counter)


def _rewrite_nested_class(node: ast.ClassDef, mapping: Mapping[str, str], counter: _NameCounter) -> None:
    for base in node.bases:
        _rewrite_node(base, mapping, counter)
    for kw in node.keywords:
        _rewrite_node(kw.value, mapping, counter)
    for decorator in node.decorator_list:
        _rewrite_node(decorator, mapping, counter)
    if node.name in mapping:
        node.name = mapping[node.name]
    node.type_params = []
    node.body = strip_docstring(node.body)
    for stmt in node.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _rewrite_nested_function(stmt, mapping, counter, normalise_name=False)
        else:
            _rewrite_node(stmt, mapping, counter)


def _rewrite_lambda(node: ast.Lambda, mapping: Mapping[str, str], counter: _NameCounter) -> None:
    for default in node.args.defaults:
        _rewrite_node(default, mapping, counter)
    for kw_default in node.args.kw_defaults:
        if kw_default is not None:
            _rewrite_node(kw_default, mapping, counter)
    inner_map = dict(mapping)
    for arg in _iter_arg_nodes(node.args):
        replacement = counter.next_param()
        inner_map[arg.arg] = replacement
        arg.arg = replacement
    _rewrite_node(node.body, inner_map, counter)


def _rewrite_bound_attr(node: ast.AST, mapping: Mapping[str, str]) -> None:
    if isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)):
        if node.name is not None and node.name in mapping:
            node.name = mapping[node.name]
    elif isinstance(node, ast.MatchMapping):
        if node.rest is not None and node.rest in mapping:
            node.rest = mapping[node.rest]
    elif isinstance(node, ast.alias) and node.asname is not None and node.asname in mapping:
        node.asname = mapping[node.asname]


def _rewrite_children(node: ast.AST, mapping: Mapping[str, str], counter: _NameCounter) -> None:
    for _, value in ast.iter_fields(node):
        if isinstance(value, ast.AST):
            _rewrite_node(value, mapping, counter)
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, ast.AST):
                    _rewrite_node(item, mapping, counter)


def _rewrite_node(node: ast.AST, mapping: Mapping[str, str], counter: _NameCounter) -> None:
    if isinstance(node, ast.Name):
        if node.id in mapping:
            node.id = mapping[node.id]
    elif isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
        _rewrite_comprehension(node, mapping, counter)
    elif isinstance(node, ast.Lambda):
        _rewrite_lambda(node, mapping, counter)
    elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        _rewrite_nested_function(node, mapping, counter, normalise_name=True)
    elif isinstance(node, ast.ClassDef):
        _rewrite_nested_class(node, mapping, counter)
    elif isinstance(node, ast.Nonlocal):
        node.names = [mapping.get(name, name) for name in node.names]
    elif not isinstance(node, ast.Global):
        _rewrite_bound_attr(node, mapping)
        _rewrite_children(node, mapping, counter)


def _serialise_ast(value: object) -> str:
    if isinstance(value, ast.AST):
        parts: list[str] = []
        for field_name, field_value in ast.iter_fields(value):
            if field_name == "ctx" or field_value is None or field_value == []:
                continue
            parts.append(f"{field_name}={_serialise_ast(field_value)}")
        return f"{type(value).__name__}({','.join(parts)})"
    if isinstance(value, list):
        return "[" + ",".join(_serialise_ast(item) for item in value) + "]"
    return f"{type(value).__name__}:{value!r}"


def hash_normalised_body(node: _FunctionNode) -> str:
    """Alpha-normalise parameters and locals in a function body and return its 16-hex SHA-256 prefix."""
    stripped_body = copy.deepcopy(strip_docstring(node.body))
    counter = _NameCounter()
    mapping: dict[str, str] = {}
    for arg in _iter_arg_nodes(node.args):
        mapping[arg.arg] = counter.next_param()
    for local_name in _collect_scope_locals(stripped_body):
        if local_name not in mapping:
            mapping[local_name] = counter.next_var()

    for stmt in stripped_body:
        _rewrite_node(stmt, mapping, counter)

    kind = "async" if isinstance(node, ast.AsyncFunctionDef) else "sync"
    dump = f"{kind}:{_serialise_ast(ast.Module(body=stripped_body, type_ignores=[]))}"
    return hashlib.sha256(dump.encode("utf-8")).hexdigest()[:16]


def extract_functions_from_source(
    source: str,
    rel_path: str,
    *,
    min_body_lines: int = DEFAULT_MIN_BODY_LINES,
) -> list[FunctionRecord]:
    """Parse Python source and extract records for functions meeting the body-line threshold."""
    try:
        tree = ast.parse(source, filename=rel_path)
    except SyntaxError as exc:
        raise CheckConfigError(f"Cannot parse {rel_path}: {exc}") from exc

    source_lines = source.splitlines()
    records: list[FunctionRecord] = []

    def walk(parent: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(parent):
            if isinstance(child, ast.ClassDef):
                walk(child, f"{prefix}{child.name}.")
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qualname = f"{prefix}{child.name}"
                body = strip_docstring(child.body)
                if not is_trivial_stub(body):
                    body_lines = count_body_lines(body, source_lines)
                    if body_lines >= min_body_lines:
                        records.append(
                            FunctionRecord(
                                rel_path=rel_path,
                                lineno=child.lineno,
                                qualname=qualname,
                                body_lines=body_lines,
                                body_hash=hash_normalised_body(child),
                            )
                        )
                walk(child, f"{qualname}.")

    walk(tree, "")
    return records


def find_cross_file_duplicates(records: Sequence[FunctionRecord]) -> tuple[DuplicateViolation, ...]:
    """Group functions by normalised body hash and flag copies appearing in more than one file."""
    grouped: dict[str, list[FunctionRecord]] = defaultdict(list)
    for record in records:
        grouped[record.body_hash].append(record)

    violations: list[DuplicateViolation] = []
    for group in grouped.values():
        distinct_files = {item.rel_path for item in group}
        if len(distinct_files) <= 1:
            continue
        ordered = sorted(group, key=lambda item: (item.rel_path, item.lineno, item.qualname))
        first_copy = ordered[0]
        violations.extend(DuplicateViolation(duplicate=item, first_copy=first_copy) for item in ordered[1:])

    violations.sort(key=lambda item: (item.duplicate.rel_path, item.duplicate.lineno, item.duplicate.qualname))
    return tuple(violations)


def _validate_baseline_rel_path(rel_path: str, source_label: str, lineno: int) -> None:
    if rel_path.startswith("/") or "\\" in rel_path or not rel_path.endswith(".py"):
        raise CheckConfigError(
            f"Malformed baseline entry at {source_label}:{lineno}: invalid relative Python path {rel_path!r}."
        )
    parts = rel_path.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise CheckConfigError(
            f"Malformed baseline entry at {source_label}:{lineno}: invalid path segments in {rel_path!r}."
        )


def parse_baseline_text(text: str, source_label: str) -> tuple[BaselineKey, ...]:
    """Parse and strictly validate a shrink-only baseline file."""
    entries: list[BaselineKey] = []
    seen_lines: dict[BaselineKey, int] = {}

    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _BASELINE_LINE_RE.match(stripped)
        if match is None:
            raise CheckConfigError(
                f"Malformed baseline entry at {source_label}:{lineno}: "
                "expected '<16-hex-hash> <rel/path.py>::<qualname>'."
            )
        body_hash, rel_path, qualname = match.groups()
        _validate_baseline_rel_path(rel_path, source_label, lineno)
        key = BaselineKey(body_hash=body_hash, rel_path=rel_path, qualname=qualname)
        if key in seen_lines:
            raise CheckConfigError(
                f"Duplicate baseline entry at {source_label}:{lineno}: "
                f"{key.format()} already listed on line {seen_lines[key]}."
            )
        seen_lines[key] = lineno
        entries.append(key)

    return tuple(entries)


def load_baseline(path: Path) -> tuple[BaselineKey, ...]:
    """Read and validate a baseline file from disk, failing loudly if missing or unreadable."""
    if not path.exists():
        raise CheckConfigError(f"Baseline file is missing: {path}")
    if not path.is_file():
        raise CheckConfigError(f"Baseline path is not a regular file: {path}")
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise CheckConfigError(f"Baseline file is unreadable ({path}): {exc}") from exc
    return parse_baseline_text(text, str(path))


def discover_python_files(root: Path, *, skip_dirs: frozenset[str] = DEFAULT_SKIP_DIRS) -> list[Path]:
    """Walk root deterministically and return non-symlink .py files outside skipped directories."""
    if not root.exists() or not root.is_dir():
        raise CheckConfigError(f"Repository root is not an existing directory: {root}")

    discovered: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
        dirnames[:] = sorted(name for name in dirnames if name not in skip_dirs)
        current = Path(dirpath)
        for filename in sorted(filenames):
            if not filename.endswith(".py"):
                continue
            candidate = current / filename
            if candidate.is_symlink():
                continue
            discovered.append(candidate)

    discovered.sort(key=lambda item: item.relative_to(root).as_posix())
    return discovered


def evaluate_duplicates(
    violations: Sequence[DuplicateViolation],
    baseline: Sequence[BaselineKey],
    *,
    files_scanned: int,
    functions_checked: int,
) -> CheckReport:
    """Compare detected violations against the shrink-only baseline."""
    baseline_set = set(baseline)
    violation_keys = {item.key for item in violations}
    unbaselined = tuple(item for item in violations if item.key not in baseline_set)
    stale_baseline = tuple(key for key in baseline if key not in violation_keys)
    baselined_count = len(violations) - len(unbaselined)
    return CheckReport(
        files_scanned=files_scanned,
        functions_checked=functions_checked,
        unbaselined=unbaselined,
        stale_baseline=stale_baseline,
        baselined_count=baselined_count,
    )


def check_repository(
    root: Path,
    baseline_path: Path,
    *,
    min_body_lines: int = DEFAULT_MIN_BODY_LINES,
    skip_dirs: frozenset[str] = DEFAULT_SKIP_DIRS,
) -> CheckReport:
    """Scan a repository for cross-file duplicate Python function bodies against a baseline."""
    if min_body_lines < 1:
        raise CheckConfigError(f"--min-lines must be at least 1, got {min_body_lines}.")

    baseline = load_baseline(baseline_path)
    py_files = discover_python_files(root, skip_dirs=skip_dirs)

    all_records: list[FunctionRecord] = []
    for path in py_files:
        rel_path = path.relative_to(root).as_posix()
        try:
            source = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise CheckConfigError(f"Cannot read {rel_path}: {exc}") from exc
        all_records.extend(extract_functions_from_source(source, rel_path, min_body_lines=min_body_lines))

    violations = find_cross_file_duplicates(all_records)
    return evaluate_duplicates(
        violations,
        baseline,
        files_scanned=len(py_files),
        functions_checked=len(all_records),
    )


def format_report(
    report: CheckReport,
    baseline_path: Path,
    *,
    min_body_lines: int = DEFAULT_MIN_BODY_LINES,
) -> tuple[str, str]:
    """Format stdout and stderr messages for a completed check report."""
    if report.passed:
        msg = (
            f"PASS: scanned {report.files_scanned} Python files "
            f"({report.functions_checked} functions >= {min_body_lines} body lines); "
            f"0 unbaselined duplicates ({report.baselined_count} baselined, 0 stale).\n"
        )
        return msg, ""

    lines: list[str] = []
    for violation in report.unbaselined:
        dup = violation.duplicate
        first = violation.first_copy
        lines.append(
            f"FAIL: {dup.rel_path}:{dup.lineno} {dup.qualname} duplicates "
            f"{first.rel_path}:{first.lineno} {first.qualname} "
            f"(hash {dup.body_hash}, {dup.body_lines} lines). "
            "Import the existing function from its owning module or extract a shared helper."
        )
    for stale in report.stale_baseline:
        lines.append(
            f"STALE BASELINE: {stale.format()} no longer matches any cross-file duplicate. "
            f"Delete this line from {baseline_path}."
        )
    dup_word = "duplicate" if len(report.unbaselined) == 1 else "duplicates"
    stale_word = "entry" if len(report.stale_baseline) == 1 else "entries"
    lines.append(
        f"FAILED: {len(report.unbaselined)} unbaselined {dup_word} and "
        f"{len(report.stale_baseline)} stale baseline {stale_word} found "
        "(baseline is shrink-only and never auto-populated)."
    )
    return "", "\n".join(lines) + "\n"


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    """Parse CLI arguments."""
    default_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Fail on unbaselined cross-file duplicate Python function bodies or stale baseline entries.",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=default_root,
        help="Repository root to scan (default: repo root containing scripts/).",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="Path to the shrink-only baseline file (default: <root>/scripts/python-dup-bodies-baseline.txt).",
    )
    parser.add_argument(
        "--min-lines",
        type=int,
        default=DEFAULT_MIN_BODY_LINES,
        help=f"Minimum non-docstring, non-blank body lines to check (default: {DEFAULT_MIN_BODY_LINES}).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(sys.argv[1:] if argv is None else argv)
    root: Path = args.root
    baseline_path: Path = args.baseline if args.baseline is not None else root / DEFAULT_BASELINE_REL
    try:
        report = check_repository(root, baseline_path, min_body_lines=args.min_lines)
    except CheckConfigError as exc:
        sys.stderr.write(f"ERROR: {exc}\n")
        return 2

    stdout_text, stderr_text = format_report(report, baseline_path, min_body_lines=args.min_lines)
    if stdout_text:
        sys.stdout.write(stdout_text)
    if stderr_text:
        sys.stderr.write(stderr_text)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
