"""Stage 5 guard rails that don't need a database: the detectors can't peek at the answer key,
production builds leave the evaluation models out, and the loader writes safe SQL."""

import re
from pathlib import Path

import yaml

from nightswatch.evaluation.load_truth import insert_sql

DBT = Path(__file__).resolve().parents[1] / "dbt"


def test_detectors_never_read_the_answer_key():
    for sql in (DBT / "models" / "detections").glob("*.sql"):
        text = sql.read_text().lower()
        assert "ground_truth" not in text and "'evaluation'" not in text, f"{sql.name} reads the answer key"
        assert not re.search(r"ref\(\s*'(alert_matches|attack_detection|detector_scorecard|scorecard)'", text)


def test_evaluation_models_are_tagged_and_excluded_from_production_builds():
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text())
    assert "evaluation" in project["models"]["nightswatch"]["evaluation"]["+tags"]
    sources = yaml.safe_load((DBT / "models" / "evaluation" / "sources.yml").read_text())["sources"]
    assert all("evaluation" in src["config"]["tags"] for src in sources), "source tests must be excluded too"
    makefile = (DBT.parent / "Makefile").read_text()
    dbt_vars = next(line for line in makefile.splitlines() if line.startswith("DBT_VARS"))
    assert dbt_vars.count("tag:evaluation") == 2, "both the one-day and the full build must exclude it"


def test_training_window_ends_before_the_attack_days():
    vars_ = yaml.safe_load((DBT / "dbt_project.yml").read_text())["vars"]
    assert vars_["baseline_until"] == "2026-12-06"
    scenarios = DBT.parent / "scenarios"
    for name in ("demo.yaml", "demo_day2.yaml"):
        start = yaml.safe_load((scenarios / name).read_text())["simulation"]["start"]
        assert start[:10] > vars_["baseline_until"], f"{name} must start after the training window"


def test_every_detector_feeds_the_alerts_table():
    alerts = (DBT / "models" / "detections" / "alerts.sql").read_text()
    detectors = {p.stem for p in (DBT / "models" / "detections").glob("det_*.sql")}
    assert detectors == set(re.findall(r"'(det_[a-z_]+)'", alerts))


def test_truth_loader_quotes_everything():
    sql = insert_sql(
        [
            {
                "attack_id": "ATK-1",
                "attack_type": "insider_exfil",
                "start_ts_ms": 1765070400000,
                "end_ts_ms": 1765074000000,
                "actor": "o'brien",
                "targets": ["SAL-L015", "share:finance"],
                "event_count": 59,
                "description": "it's a test",
            }
        ]
    )
    assert "'o''brien'" in sql and "'it''s a test'" in sql
    assert "TIMESTAMP '2025-12-07 01:20:00.000000 UTC'" in sql
    assert "ARRAY['SAL-L015', 'share:finance']" in sql
