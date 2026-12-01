"""Static code standards audit tests enforcing AGENTS.md rules (Phase 3)."""

import ast
from pathlib import Path
import tokenize

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CORE_DIR = PROJECT_ROOT / "src" / "arb_bot" / "core"


def _iter_core_python_files() -> list[Path]:
    files = sorted(CORE_DIR.rglob("*.py"))
    assert files, f"No Python files found in {CORE_DIR}"
    return files


def test_no_float_calls_in_core() -> None:
    """Audit src/arb_bot/core/ for forbidden float(...) calls (AST + token scan)."""
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)

        # 1. AST inspection for any call to float(...) or *.float(...)
        tree = ast.parse(source, filename=str(rel_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "float":
                    violations.append(f"{rel_path}:{node.lineno} forbidden call 'float(...)'")
                elif isinstance(node.func, ast.Attribute) and node.func.attr == "float":
                    violations.append(f"{rel_path}:{node.lineno} forbidden attribute call '.float(...)'")

        # 2. Token-level scan for 'float(' outside comments and strings
        with py_file.open("rb") as fh:
            tokens = list(tokenize.tokenize(fh.readline))
        for idx in range(len(tokens) - 1):
            curr_tok = tokens[idx]
            next_tok = tokens[idx + 1]
            if (
                curr_tok.type == tokenize.NAME
                and curr_tok.string == "float"
                and next_tok.type == tokenize.OP
                and next_tok.string == "("
            ):
                violations.append(
                    f"{rel_path}:{curr_tok.start[0]} token sequence 'float(' detected"
                )

    assert not violations, (
        "Forbidden float() usage found in src/arb_bot/core/ (violates AGENTS.md):\n"
        + "\n".join(violations)
    )


def test_no_float_literals_in_core() -> None:
    """Ensure src/arb_bot/core/ contains no floating-point numeric literals."""
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))

        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, float):
                violations.append(
                    f"{rel_path}:{node.lineno} float literal {node.value!r} (use Decimal)"
                )

    assert not violations, (
        "Floating-point literals found in src/arb_bot/core/ (violates AGENTS.md):\n"
        + "\n".join(violations)
    )


def test_core_uses_loguru_not_stdlib_logging() -> None:
    """Confirm src/arb_bot/core/ does not import stdlib logging (AGENTS.md requires loguru)."""
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "logging":
                        violations.append(f"{rel_path}:{node.lineno} imports stdlib 'logging'")
            elif isinstance(node, ast.ImportFrom) and node.module == "logging":
                violations.append(f"{rel_path}:{node.lineno} imports from stdlib 'logging'")

    assert not violations, (
        "Stdlib logging found in src/arb_bot/core/ (use loguru per AGENTS.md):\n"
        + "\n".join(violations)
    )
