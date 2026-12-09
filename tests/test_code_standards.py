"""Static code standards audit tests enforcing AGENTS.md rules (Phase 3)."""

import ast
import sys
import tokenize
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src" / "arb_bot"
CORE_DIR = SRC_DIR / "core"


def _iter_core_python_files() -> list[Path]:
    files = sorted(CORE_DIR.rglob("*.py"))
    assert files, f"No Python files found in {CORE_DIR}"
    return files


def _iter_src_python_files() -> list[Path]:
    files = sorted(SRC_DIR.rglob("*.py"))
    assert files, f"No Python files found in {SRC_DIR}"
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
    """Confirm src/arb_bot/core/ does not import stdlib logging or loguru directly."""
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name in {"logging", "loguru"}:
                        violations.append(f"{rel_path}:{node.lineno} imports '{alias.name}'")
            elif isinstance(node, ast.ImportFrom) and node.module in {"logging", "loguru"}:
                violations.append(f"{rel_path}:{node.lineno} imports from '{node.module}'")

    assert not violations, (
        "Forbidden logging imports found in src/arb_bot/core/:\n"
        + "\n".join(violations)
    )


def test_core_hexagonal_import_purity() -> None:
    """Ensure src/arb_bot/core/ only imports stdlib modules and arb_bot.core.* (pydantic allowed in config.py)."""
    forbidden_stdlib = {"logging", "time", "sqlite3", "urllib", "http", "socket", "subprocess"}
    allowed_stdlib = set(sys.stdlib_module_names) - forbidden_stdlib
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))
        allow_pydantic = py_file.name == "config.py"

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if alias.name.startswith("arb_bot.core"):
                        continue
                    if top in allowed_stdlib or (allow_pydantic and top == "pydantic"):
                        continue
                    violations.append(f"{rel_path}:{node.lineno} forbidden import '{alias.name}'")
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    continue
                mod = node.module or ""
                top = mod.split(".", 1)[0]
                if mod == "arb_bot.core" or mod.startswith("arb_bot.core."):
                    continue
                if top in allowed_stdlib or (allow_pydantic and top == "pydantic"):
                    continue
                violations.append(f"{rel_path}:{node.lineno} forbidden import from '{mod}'")

    assert not violations, (
        "Hexagonal boundary violation in src/arb_bot/core/:\n" + "\n".join(violations)
    )


def test_no_wall_clock_time_in_core() -> None:
    """Ensure src/arb_bot/core/ receives explicit now_ms instead of calling time.time/monotonic."""
    violations: list[str] = []

    for py_file in _iter_core_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "time":
                        violations.append(f"{rel_path}:{node.lineno} imports 'time'")
            elif isinstance(node, ast.ImportFrom) and node.module == "time":
                violations.append(f"{rel_path}:{node.lineno} imports from 'time'")
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "time"
                and node.func.attr in {"time", "monotonic", "perf_counter", "time_ns"}
            ):
                violations.append(f"{rel_path}:{node.lineno} calls time.{node.func.attr}()")

    assert not violations, (
        "Wall-clock time access found in src/arb_bot/core/:\n" + "\n".join(violations)
    )


def test_no_reflection_port_bypasses_in_src() -> None:
    """Ensure src/arb_bot/ contains zero getattr() calls or inspect.signature() checks."""
    violations: list[str] = []

    for py_file in _iter_src_python_files():
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))

        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "getattr":
                    violations.append(f"{rel_path}:{node.lineno} forbidden call 'getattr(...)'")
                elif (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "signature"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "inspect"
                ):
                    violations.append(
                        f"{rel_path}:{node.lineno} forbidden call 'inspect.signature(...)'"
                    )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "inspect":
                        violations.append(f"{rel_path}:{node.lineno} imports 'inspect'")
            elif isinstance(node, ast.ImportFrom) and node.module == "inspect":
                violations.append(f"{rel_path}:{node.lineno} imports from 'inspect'")

    assert not violations, (
        "Reflection / port bypass found in src/arb_bot/:\n" + "\n".join(violations)
    )
