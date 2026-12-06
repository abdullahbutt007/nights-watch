"""Export Meridian's reference data — the asset inventory (CMDB) and staff directory.

Real security pipelines enrich every event from data like this: "10.20.10.42 is FIN-L042,
owned by jsmith in Finance". Spark loads these files as broadcast lookup tables.

    python -m nightswatch.simulator.reference        # writes data/reference/*.csv
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

from ..config import DATA_DIR, PROJECT_ROOT, load_config
from .company import Company, build_company

REFERENCE_DIR = DATA_DIR / "reference"


def asset_rows(company: Company) -> list[dict]:
    """One row per IP address we own. Laptops of hybrid staff have two (office + VPN)."""
    rows = []
    for e in company.employees:
        base = {"hostname": e.hostname, "asset_type": "laptop", "owner": e.username, "dept": e.dept}
        rows.append({"ip": e.ip, "network": "office", **base})
        if e.vpn_ip:
            rows.append({"ip": e.vpn_ip, "network": "vpn", **base})
    for s in company.servers.values():
        rows.append(
            {
                "ip": s.ip,
                "network": "datacentre",
                "hostname": s.name.upper(),
                "asset_type": "server",
                "owner": "it-ops",
                "dept": "IT",
            }
        )
    return rows


def user_rows(company: Company) -> list[dict]:
    return [
        {"username": e.username, "full_name": e.full_name, "dept": e.dept, "hostname": e.hostname}
        for e in company.employees
    ]


def export(out_dir: Path = REFERENCE_DIR, cfg: dict | None = None) -> dict[str, Path]:
    cfg = cfg or load_config()
    company = build_company(cfg, cfg["company"]["seed"])
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = {}
    for name, rows in (("assets", asset_rows(company)), ("users", user_rows(company))):
        path = out_dir / f"{name}.csv"
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        paths[name] = path
        print(f"wrote {len(rows):>4} rows -> {path}")
    return paths


DBT_SEEDS = PROJECT_ROOT / "dbt" / "seeds"

if __name__ == "__main__":
    if len(sys.argv) > 1:
        export(Path(sys.argv[1]))
    else:
        export(REFERENCE_DIR)  # for Spark enrichment (Stage 2)
        export(DBT_SEEDS)  # the same data as dbt seeds (Stage 4), committed so dbt and CI can use it
