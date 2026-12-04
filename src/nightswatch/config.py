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


# Every version of every data contract, oldest first. Producers may write any listed version;
# consumers must read them all. The last entry is the current one.
SCHEMA_VERSIONS = {
    "auth": ["auth_event"],
    "network": ["network_flow", "network_flow_v2"],  # v2: firewall upgrade adds app_protocol
    "dns": ["dns_query"],
    "file": ["file_access"],
    "ground_truth": ["attack_ground_truth"],
}

# The current (latest) contract for each stream.
SCHEMA_FILES = {stream: versions[-1] for stream, versions in SCHEMA_VERSIONS.items()}
