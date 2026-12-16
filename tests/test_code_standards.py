"""Static code standards, hexagonal boundaries, and Shadow Mode security checks."""

from __future__ import annotations

import ast
import re
import sys
import tokenize
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src" / "arb_bot"
CORE_DIR = SRC_DIR / "core"
SERVICES_DIR = SRC_DIR / "services"

_FORBIDDEN_SECRET_RE = re.compile(
    r"(api_secret|private_key|hmac\.new|X-MBX-APIKEY|X-BAPI-SIGN)", re.IGNORECASE
)
_POLISH_DIACRITIC_RE = re.compile(r"[ąćęłńóśźżĄĆĘŁŃÓŚŹŻ]")


def _iter_python_files(directory: Path) -> list[Path]:
    files = sorted(directory.rglob("*.py"))
    assert files, f"No Python files found in {directory}"
    return files


def test_no_float_calls_or_literals_in_core() -> None:
    violations: list[str] = []
    for py_file in _iter_python_files(CORE_DIR):
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, float):
                violations.append(f"{rel_path}:{node.lineno} float literal {node.value!r}")
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "float":
                    violations.append(f"{rel_path}:{node.lineno} forbidden call 'float(...)'")
                elif isinstance(node.func, ast.Attribute) and node.func.attr == "float":
                    violations.append(f"{rel_path}:{node.lineno} forbidden call '.float(...)'")

        with py_file.open("rb") as fh:
            tokens = list(tokenize.tokenize(fh.readline))
        for idx in range(len(tokens) - 1):
            curr_tok, next_tok = tokens[idx], tokens[idx + 1]
            if (
                curr_tok.type == tokenize.NAME
                and curr_tok.string == "float"
                and next_tok.type == tokenize.OP
                and next_tok.string == "("
            ):
                violations.append(f"{rel_path}:{curr_tok.start[0]} token 'float(' detected")

    assert not violations, "Forbidden float usage in src/arb_bot/core/:\n" + "\n".join(violations)


def test_core_hexagonal_import_purity_and_no_wall_clock() -> None:
    forbidden_stdlib = {"logging", "time", "sqlite3", "urllib", "http", "socket", "subprocess"}
    allowed_stdlib = set(sys.stdlib_module_names) - forbidden_stdlib
    violations: list[str] = []

    for py_file in _iter_python_files(CORE_DIR):
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))
        allow_pydantic = py_file.name == "config.py"

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    if alias.name.startswith("arb_bot.core") or top in allowed_stdlib:
                        continue
                    if allow_pydantic and top == "pydantic":
                        continue
                    violations.append(f"{rel_path}:{node.lineno} forbidden import '{alias.name}'")
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                mod = node.module or ""
                top = mod.split(".", 1)[0]
                if mod == "arb_bot.core" or mod.startswith("arb_bot.core.") or top in allowed_stdlib:
                    continue
                if allow_pydantic and top == "pydantic":
                    continue
                violations.append(f"{rel_path}:{node.lineno} forbidden import from '{mod}'")
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "time"
                and node.func.attr in {"time", "monotonic", "perf_counter", "time_ns"}
            ):
                violations.append(f"{rel_path}:{node.lineno} calls time.{node.func.attr}()")

    assert not violations, "Hexagonal boundary violation in core/:\n" + "\n".join(violations)


def test_no_reflection_or_concrete_adapter_isinstance_in_services() -> None:
    reflection_violations: list[str] = []
    for py_file in _iter_python_files(SRC_DIR):
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(rel_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "getattr":
                    reflection_violations.append(f"{rel_path}:{node.lineno} calls getattr()")
                elif (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "signature"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "inspect"
                ):
                    reflection_violations.append(f"{rel_path}:{node.lineno} calls inspect.signature()")
            elif isinstance(node, ast.Import) and any(a.name == "inspect" for a in node.names):
                reflection_violations.append(f"{rel_path}:{node.lineno} imports inspect")
            elif isinstance(node, ast.ImportFrom) and node.module == "inspect":
                reflection_violations.append(f"{rel_path}:{node.lineno} imports from inspect")

    assert not reflection_violations, "\n".join(reflection_violations)

    concrete_adapters = {"SqliteRepository", "RedisBus", "PaperExecutor"}
    adapter_violations: list[str] = []
    for py_file in _iter_python_files(SERVICES_DIR):
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(rel_path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "isinstance"
                and len(node.args) >= 2
            ):
                target_names = [n.id for n in ast.walk(node.args[1]) if isinstance(n, ast.Name)]
                bad = [name for name in target_names if name in concrete_adapters]
                if bad:
                    adapter_violations.append(f"{rel_path}:{node.lineno} isinstance check on {bad}")

    assert not adapter_violations, "\n".join(adapter_violations)


def test_shadow_mode_security_and_english_only_repo() -> None:
    secret_hits: list[str] = []
    diacritic_hits: list[str] = []

    for py_file in _iter_python_files(SRC_DIR):
        text = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        if match := _FORBIDDEN_SECRET_RE.search(text):
            secret_hits.append(f"{rel_path}: matched '{match.group(0)}'")
        if match := _POLISH_DIACRITIC_RE.search(text):
            diacritic_hits.append(f"{rel_path}: matched '{match.group(0)}'")

    for doc_path in [PROJECT_ROOT / "README.md", *(PROJECT_ROOT / "docs").glob("*.md")]:
        text = doc_path.read_text(encoding="utf-8")
        if match := _POLISH_DIACRITIC_RE.search(text):
            diacritic_hits.append(f"{doc_path.name}: matched '{match.group(0)}'")

    assert not secret_hits, "Private trading API artifacts in src/:\n" + "\n".join(secret_hits)
    assert not diacritic_hits, "Non-English characters detected:\n" + "\n".join(diacritic_hits)


def test_podman_compose_and_ci_hardening() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    assert compose["networks"]["arb_internal"]["internal"] is True
    for svc_name in ("redis", "ingestor", "engine"):
        svc = compose["services"][svc_name]
        assert svc["read_only"] is True
        assert "ALL" in svc["cap_drop"]
        assert "no-new-privileges:true" in svc["security_opt"]
    assert compose["services"]["engine"]["networks"] == ["arb_internal"]

    ci_workflow = PROJECT_ROOT / ".github" / "workflows" / "ci.yml"
    ci_text = ci_workflow.read_text(encoding="utf-8")
    assert "ruff" in ci_text and "mypy" in ci_text and "pytest" in ci_text
