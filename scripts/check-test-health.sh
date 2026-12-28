#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PY_BIN="${PYTHON:-python3}"

"$PY_BIN" - <<'PY'
from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path

MAX_PROD_FILE_LINES = 1200
MAX_TEST_FILE_LINES = 1500
MIN_TEST_METHODS = 395

PROD_EXTS = (".py", ".sql", ".html", ".js")
LEGACY_PROD_FILE_CEILINGS: dict[str, int] = {}
LEGACY_TEST_FILE_CEILINGS: dict[str, int] = {}

FRAGMENT_FILENAME_RE = re.compile(r"(?:stage|round|phase|issue|bug|pr)[0-9]|_final_test\.py$", re.IGNORECASE)
FRAGMENT_METHOD_RE = re.compile(r"^test_(?:b|issue|bug|pr)[0-9]+", re.IGNORECASE)

FORBIDDEN_INSPECT_FUNCS = {"getsource", "getsourcelines", "findsource", "getcomments"}
ALLOWED_ASSET_BASENAMES = {"schema.sql", "console_preview.js", "console.html", "console_app.js"}


def git_paths(*args: str) -> set[str]:
    out = subprocess.check_output(["git", *args, "-z"])
    return {os.fsdecode(p) for p in out.split(b"\0") if p}


def git_index_blob(rel: str) -> str | None:
    try:
        raw = subprocess.check_output(["git", "show", ":" + rel], stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return None
    if b"\x00" in raw:
        return None
    return raw.decode("utf-8", errors="replace")


def read_worktree_text(rel: str) -> str | None:
    path = Path(rel)
    if not path.is_file() or path.is_symlink():
        return None
    raw_bytes = path.read_bytes()
    if b"\x00" in raw_bytes:
        return None
    return raw_bytes.decode("utf-8", errors="replace")


def fmt_loc(rel: str, source: str, lineno: int | None = None) -> str:
    suffix = f" ({source})" if source != "worktree" else ""
    if lineno is not None:
        return f"{rel}:{lineno}{suffix}"
    return f"{rel}{suffix}"


def extract_string_constants(node: ast.AST) -> list[str]:
    return [
        sub.value
        for sub in ast.walk(node)
        if isinstance(sub, ast.Constant) and isinstance(sub.value, str)
    ]


def expr_is_src_tainted(expr: ast.AST, tainted_vars: set[str]) -> bool:
    strs = extract_string_constants(expr)
    joined = "/".join(strs)
    if any(a in joined for a in ALLOWED_ASSET_BASENAMES):
        return False
    if any(isinstance(sub, ast.Attribute) and sub.attr == "__file__" for sub in ast.walk(expr)):
        return True
    if any(isinstance(sub, ast.Name) and sub.id in tainted_vars for sub in ast.walk(expr)):
        return True
    if (
        "tele_mess_core" in joined
        or strs == ["src"]
        or ("src" in strs and any(s.endswith(".py") for s in strs))
        or any("tele_mess_core/" in s or s == "src" or s.startswith("src/") for s in strs)
    ):
        return True
    return False


def collect_target_names(target: ast.AST) -> list[str]:
    return [sub.id for sub in ast.walk(target) if isinstance(sub, ast.Name)]


def check_ast_anti_cement(tree: ast.AST, rel: str, source: str, errors: list[str]) -> None:
    inspect_module_aliases: set[str] = {"inspect"}
    forbidden_func_aliases: set[str] = set()
    assignments: list[tuple[list[str], ast.AST]] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "inspect":
                    inspect_module_aliases.add(alias.asname or alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module == "inspect":
            for alias in node.names:
                if alias.name in FORBIDDEN_INSPECT_FUNCS:
                    forbidden_func_aliases.add(alias.asname or alias.name)
        elif isinstance(node, ast.Assign):
            names: list[str] = []
            for t in node.targets:
                names.extend(collect_target_names(t))
            assignments.append((names, node.value))
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            assignments.append((collect_target_names(node.target), node.value))

    # Fixed-point propagation of production-source path variables
    src_tainted_vars: set[str] = set()
    changed = True
    while changed:
        changed = False
        for names, val_expr in assignments:
            if expr_is_src_tainted(val_expr, src_tainted_vars):
                for n in names:
                    if n not in src_tainted_vars:
                        src_tainted_vars.add(n)
                        changed = True

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "__file__":
            errors.append(
                f"{fmt_loc(rel, source, node.lineno)}: accessing module.__file__ in tests is forbidden (anti-cement)"
            )
            continue

        if not isinstance(node, ast.Call):
            continue

        func = node.func
        # 1. inspect.getsource / aliased inspection helpers
        if isinstance(func, ast.Name) and func.id in forbidden_func_aliases:
            errors.append(
                f"{fmt_loc(rel, source, node.lineno)}: {func.id}() source inspection in tests is forbidden (anti-cement)"
            )
            continue
        if (
            isinstance(func, ast.Attribute)
            and func.attr in FORBIDDEN_INSPECT_FUNCS
            and (not isinstance(func.value, ast.Name) or func.value.id in inspect_module_aliases)
        ):
            errors.append(
                f"{fmt_loc(rel, source, node.lineno)}: inspect.{func.attr}() in tests is forbidden (anti-cement)"
            )
            continue

        # 2. File-reading calls: open(...), io.open(...), <expr>.read_text(...), <expr>.read_bytes(...), <expr>.open(...)
        target_exprs: list[ast.AST] = []
        is_builtin_or_io_open = (
            (isinstance(func, ast.Name) and func.id == "open")
            or (
                isinstance(func, ast.Attribute)
                and func.attr == "open"
                and isinstance(func.value, ast.Name)
                and func.value.id == "io"
            )
        )
        if is_builtin_or_io_open:
            if node.args:
                target_exprs.append(node.args[0])
            for kw in node.keywords:
                if kw.arg == "file":
                    target_exprs.append(kw.value)
        elif isinstance(func, ast.Attribute) and func.attr in ("read_text", "read_bytes", "open"):
            target_exprs.append(func.value)

        for expr in target_exprs:
            strs = extract_string_constants(expr)
            if any(a in "/".join(strs) for a in ALLOWED_ASSET_BASENAMES):
                continue
            if expr_is_src_tainted(expr, src_tainted_vars):
                errors.append(
                    f"{fmt_loc(rel, source, node.lineno)}: reading production Python source text in tests is forbidden (anti-cement)"
                )


def inspect_test_snapshot(rel: str, source: str, raw: str, ceiling: int, is_test_module: bool, errors: list[str]) -> int:
    line_count = len(raw.splitlines())
    if line_count > ceiling:
        errors.append(
            f"{fmt_loc(rel, source)}: {line_count} lines exceeds {ceiling}-line test file ceiling"
        )
    try:
        tree = ast.parse(raw, filename=rel)
    except SyntaxError as exc:
        errors.append(f"{fmt_loc(rel, source, exc.lineno)}: syntax error: {exc.msg}")
        return 0

    method_count = 0
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if FRAGMENT_METHOD_RE.match(node.name):
                errors.append(
                    f"{fmt_loc(rel, source, node.lineno)}: {node.name} uses ticket/bug ID naming"
                )
            if is_test_module and node.name.startswith("test_"):
                method_count += 1
        elif isinstance(node, ast.ImportFrom):
            if node.module and (node.module == "tests" or node.module.startswith("tests.")):
                errors.append(
                    f"{fmt_loc(rel, source, node.lineno)}: 'from {node.module} import ...' breaks unittest discover -s tests"
                )
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "tests" or alias.name.startswith("tests."):
                    errors.append(
                        f"{fmt_loc(rel, source, node.lineno)}: 'import {alias.name}' breaks unittest discover -s tests"
                    )

    check_ast_anti_cement(tree, rel, source, errors)
    return method_count


tracked = git_paths("ls-files")
staged = git_paths("diff", "--cached", "--name-only", "--diff-filter=ACMRT")
staged_deleted = git_paths("diff", "--cached", "--name-only", "--diff-filter=D")
all_files = sorted(
    p
    for p in (tracked | staged)
    if (Path(p).is_file() and not Path(p).is_symlink()) or (p in (tracked | staged) and not Path(p).is_symlink())
)

prod_files = [p for p in all_files if p.startswith("src/") and p.endswith(PROD_EXTS)]
test_files = [p for p in all_files if p.startswith("tests/") and p.endswith(".py")]

errors: list[str] = []

# 1. 0-Exemption Prod File Ratchet (check both worktree and index independently when they differ)
for rel in prod_files:
    ceiling = LEGACY_PROD_FILE_CEILINGS.get(rel, MAX_PROD_FILE_LINES)
    wt = read_worktree_text(rel)
    idx = None if rel in staged_deleted else git_index_blob(rel)
    if wt is not None and len(wt.splitlines()) > ceiling:
        errors.append(f"{fmt_loc(rel, 'worktree')}: {len(wt.splitlines())} lines exceeds {ceiling}-line production file ceiling")
    if idx is not None and idx != wt and len(idx.splitlines()) > ceiling:
        errors.append(f"{fmt_loc(rel, 'index')}: {len(idx.splitlines())} lines exceeds {ceiling}-line production file ceiling")

# 2. 0-Exemption Test File Ratchet, Anti-Fragment Naming, AST Anti-Cement, Import Hygiene & Independent Count Floors
worktree_test_methods = 0
index_test_methods = 0

for rel in test_files:
    basename = Path(rel).name
    if FRAGMENT_FILENAME_RE.search(basename):
        errors.append(f"{rel}: fragment/ticket test filename forbidden; name tests after behavior")

    ceiling = LEGACY_TEST_FILE_CEILINGS.get(rel, MAX_TEST_FILE_LINES)
    is_test_module = basename.startswith("test_")

    wt_text = read_worktree_text(rel)
    idx_text = None if rel in staged_deleted else git_index_blob(rel)

    wt_count: int | None = None
    if wt_text is not None:
        wt_count = inspect_test_snapshot(rel, "worktree", wt_text, ceiling, is_test_module, errors)
        worktree_test_methods += wt_count

    if idx_text is not None:
        if wt_text is not None and idx_text == wt_text and wt_count is not None:
            index_test_methods += wt_count
        else:
            index_test_methods += inspect_test_snapshot(rel, "index", idx_text, ceiling, is_test_module, errors)

if worktree_test_methods < MIN_TEST_METHODS:
    errors.append(
        f"test-count-floor (worktree): found {worktree_test_methods} test methods across tests/test_*.py (minimum {MIN_TEST_METHODS})"
    )
if (tracked or staged) and index_test_methods < MIN_TEST_METHODS:
    errors.append(
        f"test-count-floor (index): found {index_test_methods} staged/tracked test methods across tests/test_*.py (minimum {MIN_TEST_METHODS})"
    )

if errors:
    print("TEST HEALTH CHECK FAILED:", file=sys.stderr)
    for e in errors:
        print(" ", e, file=sys.stderr)
    sys.exit(1)

print(
    f"check-test-health: OK ({len(prod_files)} prod files <= {MAX_PROD_FILE_LINES}, "
    f"{len(test_files)} test files <= {MAX_TEST_FILE_LINES}, {worktree_test_methods} test methods >= {MIN_TEST_METHODS})"
)
PY
