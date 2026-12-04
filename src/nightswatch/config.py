"""Loads config/simulation.yaml into a plain dict with a couple of helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = PROJECT_ROOT / "config" / "simulation.yaml"
SCHEMA_DIR = PROJECT_ROOT / "schemas"
DATA_DIR = PROJECT_ROOT / "data"


def load_config(path: str | Path | None = None) -> dict[str, Any]:
    with open(path or DEFAULT_CONFIG, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def load_schema_str(name: str) -> str:
    return (SCHEMA_DIR / f"{name}.avsc").read_text(encoding="utf-8")


# Which schema file belongs to which logical stream.
SCHEMA_FILES = {
    "auth": "auth_event",
    "network": "network_flow",
    "dns": "dns_query",
    "file": "file_access",
    "ground_truth": "attack_ground_truth",
}
