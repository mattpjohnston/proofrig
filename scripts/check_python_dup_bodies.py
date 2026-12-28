#!/usr/bin/env python3
"""Check for cross-file duplicate Python function bodies against a shrink-only baseline."""

from __future__ import annotations

import argparse
import ast
import copy
import hashlib
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

DEFAULT_MIN_BODY_LINES = 6
DEFAULT_BASELINE_REL = Path("scripts/python-dup-bodies-baseline.txt")
FIRST_PARTY_AGENT_SKILLS: frozenset[str] = frozenset({"verify-proofrig"})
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
_PYTHON_SHEBANG_RE = re.compile(rb"^#![^\r\n]*\bpython(?:3(?:\.\d+)?)?\b")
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
    added_baseline: tuple[BaselineKey, ...] = ()
    base_ref: str | None = None

    @property
    def passed(self) -> bool:
        """Return True only when there are no unbaselined duplicates, stale entries, or baseline growth."""
        return not self.unbaselined and not self.stale_baseline and not self.added_baseline


@dataclass(frozen=True, slots=True)
class _ScopeBindings:
    locals: tuple[str, ...]
    excluded: frozenset[str]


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


def _normalise_block_ann_assigns(stmts: list[ast.stmt], *, preserve_non_empty: bool) -> list[ast.stmt]:
    if not stmts:
        return []
    result: list[ast.stmt] = []
    for stmt in stmts:
        if isinstance(stmt, ast.AnnAssign):
            if stmt.value is not None:
                result.append(ast.copy_location(ast.Assign(targets=[stmt.target], value=stmt.value), stmt))
            continue
        _normalise_compound_ann_assigns(stmt)
        result.append(stmt)
    if preserve_non_empty and not result:
        return [ast.copy_location(ast.Pass(), stmts[0])]
    return result


def _normalise_compound_ann_assigns(stmt: ast.stmt) -> None:
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return
    if isinstance(stmt, (ast.If, ast.For, ast.AsyncFor, ast.While)):
        stmt.body = _normalise_block_ann_assigns(stmt.body, preserve_non_empty=True)
        stmt.orelse = _normalise_block_ann_assigns(stmt.orelse, preserve_non_empty=False)
    elif isinstance(stmt, (ast.With, ast.AsyncWith)):
        stmt.body = _normalise_block_ann_assigns(stmt.body, preserve_non_empty=True)
    elif isinstance(stmt, (ast.Try, ast.TryStar)):
        stmt.body = _normalise_block_ann_assigns(stmt.body, preserve_non_empty=True)
        for handler in stmt.handlers:
            handler.body = _normalise_block_ann_assigns(handler.body, preserve_non_empty=True)
        stmt.orelse = _normalise_block_ann_assigns(stmt.orelse, preserve_non_empty=False)
        stmt.finalbody = _normalise_block_ann_assigns(stmt.finalbody, preserve_non_empty=False)
    elif isinstance(stmt, ast.Match):
        for case in stmt.cases:
            case.body = _normalise_block_ann_assigns(case.body, preserve_non_empty=True)


def count_normalised_body_lines(body: Sequence[ast.stmt]) -> int:
    """Count non-blank lines in the canonical ast.unparse representation of a normalised body."""
    if not body:
        return 0
    module = ast.fix_missing_locations(ast.Module(body=list(body), type_ignores=[]))
    unparsed = ast.unparse(module)
    return sum(1 for line in unparsed.splitlines() if line.strip())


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


def _collect_pattern_bound_names(node: ast.AST, out: list[str]) -> None:
    if isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name is not None:
        out.append(node.name)
    elif isinstance(node, ast.MatchMapping) and node.rest is not None:
        out.append(node.rest)
    for child in ast.iter_child_nodes(node):
        _collect_pattern_bound_names(child, out)


def _collect_walrus_targets(node: ast.AST, add: list[str], seen: set[str]) -> None:
    if isinstance(node, ast.NamedExpr) and isinstance(node.target, ast.Name) and node.target.id not in seen:
        seen.add(node.target.id)
        add.append(node.target.id)
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.Lambda):
            for default in child.args.defaults:
                _collect_walrus_targets(default, add, seen)
            for kw_default in child.args.kw_defaults:
                if kw_default is not None:
                    _collect_walrus_targets(kw_default, add, seen)
        elif not isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            _collect_walrus_targets(child, add, seen)


def _record_import_bindings(
    node: ast.Import | ast.ImportFrom,
    record_local: list[str],
    seen: set[str],
    excluded: set[str],
) -> None:
    for alias in node.names:
        if alias.asname is not None:
            if alias.asname not in seen:
                seen.add(alias.asname)
                record_local.append(alias.asname)
        elif isinstance(node, ast.Import):
            excluded.add(alias.name.split(".", 1)[0])
        elif alias.name != "*":
            excluded.add(alias.name)


def _node_bound_local_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        return node.id
    if isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)):
        return node.name
    if isinstance(node, ast.MatchMapping):
        return node.rest
    return None


def _collect_scope_bindings(stmts: Sequence[ast.stmt]) -> _ScopeBindings:
    external_names: set[str] = set()
    excluded: set[str] = set()
    bound: list[str] = []
    seen: set[str] = set()

    def record(name: str | None) -> None:
        if name is not None and name not in seen:
            seen.add(name)
            bound.append(name)

    def walk(node: ast.AST) -> None:
        if isinstance(node, ast.Global):
            external_names.update(node.names)
            excluded.update(node.names)
            return
        if isinstance(node, ast.Nonlocal):
            external_names.update(node.names)
            return
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            _record_import_bindings(node, bound, seen, excluded)
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            record(node.name)
            return
        if isinstance(node, ast.Lambda):
            for default in node.args.defaults:
                _collect_walrus_targets(default, bound, seen)
            for kw_default in node.args.kw_defaults:
                if kw_default is not None:
                    _collect_walrus_targets(kw_default, bound, seen)
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            _collect_walrus_targets(node, bound, seen)
            return
        record(_node_bound_local_name(node))
        for child in ast.iter_child_nodes(node):
            walk(child)

    for stmt in stmts:
        walk(stmt)
    local_names = tuple(name for name in bound if name not in external_names and name not in excluded)
    return _ScopeBindings(locals=local_names, excluded=frozenset(excluded))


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
    outer_map: Mapping[str, str],
    counter: _NameCounter,
    *,
    normalise_name: bool,
    eval_map: Mapping[str, str] | None = None,
) -> None:
    header_map = outer_map if eval_map is None else eval_map
    for decorator in node.decorator_list:
        _rewrite_node(decorator, header_map, counter)
    for default in node.args.defaults:
        _rewrite_node(default, header_map, counter)
    for kw_default in node.args.kw_defaults:
        if kw_default is not None:
            _rewrite_node(kw_default, header_map, counter)

    if normalise_name and node.name in header_map:
        node.name = header_map[node.name]
    node.returns = None
    node.type_params = []

    node.body = _normalise_block_ann_assigns(strip_docstring(node.body), preserve_non_empty=False)
    bindings = _collect_scope_bindings(node.body)

    inner_map = {name: mapped for name, mapped in outer_map.items() if name not in bindings.excluded}
    param_names: set[str] = set()
    for arg in _iter_arg_nodes(node.args):
        arg.annotation = None
        param_names.add(arg.arg)
        replacement = counter.next_param()
        inner_map[arg.arg] = replacement
        arg.arg = replacement

    for local_name in bindings.locals:
        if local_name not in param_names:
            inner_map[local_name] = counter.next_var()
    for stmt in node.body:
        _rewrite_node(stmt, inner_map, counter)


def _rewrite_class_target(target: ast.AST, class_map: dict[str, str], counter: _NameCounter) -> list[str]:
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, (ast.Tuple, ast.List)):
        bound: list[str] = []
        for elt in target.elts:
            bound.extend(_rewrite_class_target(elt, class_map, counter))
        return bound
    if isinstance(target, ast.Starred):
        return _rewrite_class_target(target.value, class_map, counter)
    _rewrite_node(target, class_map, counter)
    return []


def _shadow_class_names(class_map: dict[str, str], names: Sequence[str]) -> None:
    for name in names:
        class_map.pop(name, None)


def _rewrite_class_try_or_match(
    stmt: ast.stmt,
    class_map: dict[str, str],
    outer_map: Mapping[str, str],
    counter: _NameCounter,
) -> bool:
    if isinstance(stmt, (ast.Try, ast.TryStar)):
        _rewrite_class_statements(stmt.body, class_map, outer_map, counter)
        for handler in stmt.handlers:
            if handler.type is not None:
                _rewrite_node(handler.type, class_map, counter)
            if handler.name is not None:
                class_map.pop(handler.name, None)
            _rewrite_class_statements(handler.body, class_map, outer_map, counter)
        _rewrite_class_statements(stmt.orelse, class_map, outer_map, counter)
        _rewrite_class_statements(stmt.finalbody, class_map, outer_map, counter)
        return True
    if isinstance(stmt, ast.Match):
        _rewrite_node(stmt.subject, class_map, counter)
        for case in stmt.cases:
            bound: list[str] = []
            _collect_pattern_bound_names(case.pattern, bound)
            _shadow_class_names(class_map, bound)
            if case.guard is not None:
                _rewrite_node(case.guard, class_map, counter)
            _rewrite_class_statements(case.body, class_map, outer_map, counter)
        return True
    return False


def _rewrite_class_compound_stmt(
    stmt: ast.stmt,
    class_map: dict[str, str],
    outer_map: Mapping[str, str],
    counter: _NameCounter,
) -> bool:
    if isinstance(stmt, (ast.If, ast.While)):
        _rewrite_node(stmt.test, class_map, counter)
        _rewrite_class_statements(stmt.body, class_map, outer_map, counter)
        _rewrite_class_statements(stmt.orelse, class_map, outer_map, counter)
        return True
    if isinstance(stmt, (ast.For, ast.AsyncFor)):
        _rewrite_node(stmt.iter, class_map, counter)
        _shadow_class_names(class_map, _rewrite_class_target(stmt.target, class_map, counter))
        _rewrite_class_statements(stmt.body, class_map, outer_map, counter)
        _rewrite_class_statements(stmt.orelse, class_map, outer_map, counter)
        return True
    if isinstance(stmt, (ast.With, ast.AsyncWith)):
        for item in stmt.items:
            _rewrite_node(item.context_expr, class_map, counter)
            if item.optional_vars is not None:
                _shadow_class_names(class_map, _rewrite_class_target(item.optional_vars, class_map, counter))
        _rewrite_class_statements(stmt.body, class_map, outer_map, counter)
        return True
    return _rewrite_class_try_or_match(stmt, class_map, outer_map, counter)


def _rewrite_class_simple_stmt(
    stmt: ast.stmt,
    class_map: dict[str, str],
    outer_map: Mapping[str, str],
    counter: _NameCounter,
) -> None:
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
        _rewrite_nested_function(stmt, outer_map, counter, normalise_name=False, eval_map=class_map)
        class_map.pop(stmt.name, None)
    elif isinstance(stmt, ast.ClassDef):
        _rewrite_nested_class(stmt, class_map, outer_map, counter, normalise_name=False)
        class_map.pop(stmt.name, None)
    elif isinstance(stmt, ast.Assign):
        _rewrite_node(stmt.value, class_map, counter)
        for target in stmt.targets:
            _shadow_class_names(class_map, _rewrite_class_target(target, class_map, counter))
    elif isinstance(stmt, ast.AnnAssign):
        _rewrite_node(stmt.annotation, class_map, counter)
        if stmt.value is not None:
            _rewrite_node(stmt.value, class_map, counter)
        _shadow_class_names(class_map, _rewrite_class_target(stmt.target, class_map, counter))
    elif isinstance(stmt, ast.AugAssign):
        _rewrite_node(stmt.value, class_map, counter)
        _shadow_class_names(class_map, _rewrite_class_target(stmt.target, class_map, counter))
    elif isinstance(stmt, (ast.Import, ast.ImportFrom)):
        for alias in stmt.names:
            bound_name = alias.asname or (alias.name.split(".", 1)[0] if isinstance(stmt, ast.Import) else alias.name)
            class_map.pop(bound_name, None)
    else:
        _rewrite_node(stmt, class_map, counter)


def _rewrite_class_statements(
    stmts: list[ast.stmt],
    class_map: dict[str, str],
    outer_map: Mapping[str, str],
    counter: _NameCounter,
) -> None:
    for stmt in stmts:
        if not _rewrite_class_compound_stmt(stmt, class_map, outer_map, counter):
            _rewrite_class_simple_stmt(stmt, class_map, outer_map, counter)


def _rewrite_nested_class(
    node: ast.ClassDef,
    header_map: Mapping[str, str],
    outer_map: Mapping[str, str],
    counter: _NameCounter,
    *,
    normalise_name: bool,
) -> None:
    for base in node.bases:
        _rewrite_node(base, header_map, counter)
    for kw in node.keywords:
        _rewrite_node(kw.value, header_map, counter)
    for decorator in node.decorator_list:
        _rewrite_node(decorator, header_map, counter)
    if normalise_name and node.name in header_map:
        node.name = header_map[node.name]
    node.type_params = []
    node.body = strip_docstring(node.body)
    class_map = dict(outer_map)
    _rewrite_class_statements(node.body, class_map, outer_map, counter)


def _rewrite_lambda(node: ast.Lambda, mapping: Mapping[str, str], counter: _NameCounter) -> None:
    for default in node.args.defaults:
        _rewrite_node(default, mapping, counter)
    for kw_default in node.args.kw_defaults:
        if kw_default is not None:
            _rewrite_node(kw_default, mapping, counter)
    inner_map = dict(mapping)
    param_names: set[str] = set()
    for arg in _iter_arg_nodes(node.args):
        param_names.add(arg.arg)
        replacement = counter.next_param()
        inner_map[arg.arg] = replacement
        arg.arg = replacement
    walrus_names: list[str] = []
    _collect_walrus_targets(node.body, walrus_names, set())
    for name in walrus_names:
        if name not in param_names:
            inner_map[name] = counter.next_var()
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
        _rewrite_nested_class(node, mapping, mapping, counter, normalise_name=True)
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


def normalise_function_body(node: _FunctionNode, *, is_top_level: bool = False) -> list[ast.stmt]:
    """Return a deep-copied, docstring-stripped, alpha-normalised statement list for node."""
    stripped_body = _normalise_block_ann_assigns(
        copy.deepcopy(strip_docstring(node.body)),
        preserve_non_empty=False,
    )
    bindings = _collect_scope_bindings(stripped_body)
    counter = _NameCounter()
    mapping: dict[str, str] = {}
    for arg in _iter_arg_nodes(node.args):
        mapping[arg.arg] = counter.next_param()
    for local_name in bindings.locals:
        if local_name not in mapping:
            mapping[local_name] = counter.next_var()
    if is_top_level and node.name not in mapping and node.name not in bindings.excluded:
        mapping[node.name] = "$self"

    for stmt in stripped_body:
        _rewrite_node(stmt, mapping, counter)
    return stripped_body


def hash_normalised_statements(stmts: Sequence[ast.stmt], *, is_async: bool) -> str:
    """Hash a normalised statement list in a Python 3.12+ version-invariant format."""
    kind = "async" if is_async else "sync"
    dump = f"{kind}:{_serialise_ast(ast.Module(body=list(stmts), type_ignores=[]))}"
    return hashlib.sha256(dump.encode("utf-8")).hexdigest()[:16]


def hash_normalised_body(node: _FunctionNode, *, is_top_level: bool = False) -> str:
    """Alpha-normalise parameters and locals in a function body and return its 16-hex SHA-256 prefix."""
    normalised = normalise_function_body(node, is_top_level=is_top_level)
    return hash_normalised_statements(normalised, is_async=isinstance(node, ast.AsyncFunctionDef))


def extract_functions_from_source(
    source: str | bytes,
    rel_path: str,
    *,
    min_body_lines: int = DEFAULT_MIN_BODY_LINES,
) -> list[FunctionRecord]:
    """Parse Python source and extract records for functions meeting the canonical body-line threshold."""
    try:
        tree = ast.parse(source, filename=rel_path)
    except (SyntaxError, UnicodeDecodeError, ValueError) as exc:
        raise CheckConfigError(f"Cannot parse {rel_path}: {exc}") from exc

    records: list[FunctionRecord] = []

    def walk(parent: ast.AST, prefix: str, *, is_top_level: bool) -> None:
        for child in ast.iter_child_nodes(parent):
            if isinstance(child, ast.ClassDef):
                walk(child, f"{prefix}{child.name}.", is_top_level=False)
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qualname = f"{prefix}{child.name}"
                normalised = normalise_function_body(child, is_top_level=is_top_level)
                if not is_trivial_stub(normalised):
                    body_lines = count_normalised_body_lines(normalised)
                    if body_lines >= min_body_lines:
                        records.append(
                            FunctionRecord(
                                rel_path=rel_path,
                                lineno=child.lineno,
                                qualname=qualname,
                                body_lines=body_lines,
                                body_hash=hash_normalised_statements(
                                    normalised,
                                    is_async=isinstance(child, ast.AsyncFunctionDef),
                                ),
                            )
                        )
                walk(child, f"{qualname}.", is_top_level=False)
            else:
                walk(child, prefix, is_top_level=is_top_level)

    walk(tree, "", is_top_level=True)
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
    if rel_path.startswith("/") or "\\" in rel_path:
        raise CheckConfigError(
            f"Malformed baseline entry at {source_label}:{lineno}: invalid relative Python path {rel_path!r}."
        )
    parts = rel_path.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise CheckConfigError(
            f"Malformed baseline entry at {source_label}:{lineno}: invalid path segments in {rel_path!r}."
        )
    filename = parts[-1]
    if "." in filename and not filename.endswith(".py"):
        raise CheckConfigError(
            f"Malformed baseline entry at {source_label}:{lineno}: invalid relative Python path {rel_path!r}."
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


def load_base_ref_baseline(root: Path, baseline_path: Path, base_ref: str) -> tuple[BaselineKey, ...] | None:
    """Load the baseline file from a Git base ref, returning None only if it does not yet exist there."""
    try:
        rel_posix = baseline_path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError as exc:
        raise CheckConfigError(
            f"Baseline path {baseline_path} must reside under repository root {root} when using --base-ref."
        ) from exc

    verify = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--verify", f"{base_ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if verify.returncode != 0:
        detail = verify.stderr.strip() or f"exit {verify.returncode}"
        raise CheckConfigError(f"Invalid --base-ref {base_ref!r}: {detail}")

    exists = subprocess.run(
        ["git", "-C", str(root), "cat-file", "-e", f"{base_ref}:{rel_posix}"],
        capture_output=True,
        check=False,
    )
    if exists.returncode != 0:
        return None

    show = subprocess.run(
        ["git", "-C", str(root), "show", f"{base_ref}:{rel_posix}"],
        capture_output=True,
        check=False,
    )
    if show.returncode != 0:
        detail = show.stderr.decode("utf-8", errors="replace").strip()
        raise CheckConfigError(f"Cannot read {base_ref}:{rel_posix}: {detail}")
    try:
        text = show.stdout.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CheckConfigError(f"Base baseline {base_ref}:{rel_posix} is not valid UTF-8: {exc}") from exc
    return parse_baseline_text(text, f"{base_ref}:{rel_posix}")


def _is_excluded_rel_path(rel_posix: str, skip_dirs: frozenset[str]) -> bool:
    parts = PurePosixPath(rel_posix).parts
    if not parts:
        return True
    if any(part in skip_dirs for part in parts[:-1]):
        return True
    if parts[0] == ".cursor":
        return True
    return (
        len(parts) >= 3 and parts[0] == ".agents" and parts[1] == "skills" and parts[2] not in FIRST_PARTY_AGENT_SKILLS
    )


def _is_python_source_file(path: Path) -> bool:
    if path.name.endswith(".py"):
        return True
    if "." in path.name:
        return False
    try:
        mode = path.stat().st_mode
        if not (mode & 0o111):
            return False
        with path.open("rb") as fh:
            first_line = fh.readline(256)
    except OSError:
        return False
    return _PYTHON_SHEBANG_RE.match(first_line) is not None


def _list_git_candidates(root: Path) -> list[str] | None:
    try:
        top = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return None
    if top.returncode != 0 or Path(top.stdout.strip()).resolve() != root.resolve():
        return None

    listed = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        capture_output=True,
        check=False,
    )
    if listed.returncode != 0:
        return None
    raw = listed.stdout.decode("utf-8", errors="surrogateescape")
    return [entry for entry in raw.split("\0") if entry]


def discover_python_files(root: Path, *, skip_dirs: frozenset[str] = DEFAULT_SKIP_DIRS) -> list[Path]:
    """Return non-symlink first-party Python files and executable Python scripts under root."""
    if not root.exists() or not root.is_dir():
        raise CheckConfigError(f"Repository root is not an existing directory: {root}")

    discovered: list[Path] = []
    git_candidates = _list_git_candidates(root)
    if git_candidates is not None:
        for rel_posix in git_candidates:
            if _is_excluded_rel_path(rel_posix, skip_dirs):
                continue
            candidate = root / rel_posix
            if candidate.is_symlink() or not candidate.is_file():
                continue
            if _is_python_source_file(candidate):
                discovered.append(candidate)
    else:
        for dirpath, dirnames, filenames in os.walk(root, topdown=True, followlinks=False):
            dirnames[:] = sorted(name for name in dirnames if name not in skip_dirs and name != ".cursor")
            current = Path(dirpath)
            for filename in sorted(filenames):
                candidate = current / filename
                rel_posix = candidate.relative_to(root).as_posix()
                if _is_excluded_rel_path(rel_posix, skip_dirs):
                    continue
                if candidate.is_symlink() or not candidate.is_file():
                    continue
                if _is_python_source_file(candidate):
                    discovered.append(candidate)

    discovered.sort(key=lambda item: item.relative_to(root).as_posix())
    return discovered


def evaluate_duplicates(
    violations: Sequence[DuplicateViolation],
    baseline: Sequence[BaselineKey],
    *,
    files_scanned: int,
    functions_checked: int,
    base_baseline: Sequence[BaselineKey] | None = None,
    base_ref: str | None = None,
) -> CheckReport:
    """Compare detected violations against the shrink-only baseline using one-for-one multiset matching."""
    remaining = Counter(baseline)
    unbaselined: list[DuplicateViolation] = []
    baselined_count = 0
    for violation in violations:
        if remaining[violation.key] > 0:
            remaining[violation.key] -= 1
            baselined_count += 1
        else:
            unbaselined.append(violation)

    stale_baseline: list[BaselineKey] = []
    for key in baseline:
        if remaining[key] > 0:
            stale_baseline.append(key)
            remaining[key] -= 1

    added_baseline: list[BaselineKey] = []
    if base_baseline is not None:
        base_remaining = Counter(base_baseline)
        for key in baseline:
            if base_remaining[key] > 0:
                base_remaining[key] -= 1
            else:
                added_baseline.append(key)

    return CheckReport(
        files_scanned=files_scanned,
        functions_checked=functions_checked,
        unbaselined=tuple(unbaselined),
        stale_baseline=tuple(stale_baseline),
        baselined_count=baselined_count,
        added_baseline=tuple(added_baseline),
        base_ref=base_ref,
    )


def check_repository(
    root: Path,
    baseline_path: Path,
    *,
    min_body_lines: int = DEFAULT_MIN_BODY_LINES,
    skip_dirs: frozenset[str] = DEFAULT_SKIP_DIRS,
    base_ref: str | None = None,
) -> CheckReport:
    """Scan a repository for cross-file duplicate Python function bodies against a baseline."""
    if min_body_lines < 1:
        raise CheckConfigError(f"--min-lines must be at least 1, got {min_body_lines}.")

    baseline = load_baseline(baseline_path)
    base_baseline = load_base_ref_baseline(root, baseline_path, base_ref) if base_ref is not None else None
    py_files = discover_python_files(root, skip_dirs=skip_dirs)

    all_records: list[FunctionRecord] = []
    for path in py_files:
        rel_path = path.relative_to(root).as_posix()
        try:
            source_bytes = path.read_bytes()
        except OSError as exc:
            raise CheckConfigError(f"Cannot read {rel_path}: {exc}") from exc
        all_records.extend(extract_functions_from_source(source_bytes, rel_path, min_body_lines=min_body_lines))

    violations = find_cross_file_duplicates(all_records)
    return evaluate_duplicates(
        violations,
        baseline,
        files_scanned=len(py_files),
        functions_checked=len(all_records),
        base_baseline=base_baseline,
        base_ref=base_ref,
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
    ref_label = report.base_ref or "base ref"
    for added in report.added_baseline:
        lines.append(
            f"BASELINE GROWTH: {added.format()} was added compared to {ref_label}. "
            f"The baseline is shrink-only; remove the duplicate instead of adding this line to {baseline_path}."
        )
    dup_word = "duplicate" if len(report.unbaselined) == 1 else "duplicates"
    stale_word = "entry" if len(report.stale_baseline) == 1 else "entries"
    growth_word = "entry" if len(report.added_baseline) == 1 else "entries"
    lines.append(
        f"FAILED: {len(report.unbaselined)} unbaselined {dup_word}, "
        f"{len(report.stale_baseline)} stale baseline {stale_word}, and "
        f"{len(report.added_baseline)} added baseline {growth_word} found "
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
        help=f"Minimum canonical normalised body lines to check (default: {DEFAULT_MIN_BODY_LINES}).",
    )
    parser.add_argument(
        "--base-ref",
        default=None,
        help="Optional Git base ref used to reject added or replaced baseline entries once bootstrapped.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = parse_args(sys.argv[1:] if argv is None else argv)
    root: Path = args.root
    baseline_path: Path = args.baseline if args.baseline is not None else root / DEFAULT_BASELINE_REL
    try:
        report = check_repository(
            root,
            baseline_path,
            min_body_lines=args.min_lines,
            base_ref=args.base_ref,
        )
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
