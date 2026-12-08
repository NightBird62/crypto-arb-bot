"""Shared YAML configuration loader returning raw dicts or validated AppConfig."""

from pathlib import Path
from typing import Any

import yaml

from arb_bot.core.config import AppConfig


def load_raw_config(config_path: str | Path) -> dict[str, Any]:
    """Load YAML configuration from disk (called before starting the event loop)."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as file:
        data = yaml.safe_load(file)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid configuration format in {path}")
    return data


def load_app_config(config_path: str | Path) -> AppConfig:
    """Load and validate YAML configuration into a strongly-typed AppConfig."""
    return AppConfig.from_mapping(load_raw_config(config_path))
