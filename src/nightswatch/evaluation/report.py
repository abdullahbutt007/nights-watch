"""Print the scorecard: did we catch each attack, how fast, and how noisy were the alerts?

python -m nightswatch.evaluation.report      (make score runs it after building the scorecard)
"""

from __future__ import annotations

from ..analytics.trino_client import connect, query, render

SECTIONS = [
    (
        "Headline",
        "SELECT cast(attacks_detected AS varchar) || ' / ' || cast(attacks AS varchar) AS caught, alerts, true_alerts, "
        "false_alerts, precision, false_alerts_per_day, median_minutes_to_detect, worst_minutes_to_detect "
        "FROM lake.evaluation.scorecard",
    ),
    (
        "Every attack",
        "SELECT attack_id, attack_type, detected, alerts, detectors, top_severity, minutes_to_detect "
        "FROM lake.evaluation.attack_detection ORDER BY start_time",
    ),
    (
        "Every detector",
        "SELECT detector, alerts, true_alerts, false_alerts, precision, attacks_caught, false_alerts_per_day "
        "FROM lake.evaluation.detector_scorecard ORDER BY detector",
    ),
]


def main() -> int:
    conn = connect()
    for title, sql in SECTIONS:
        cols, rows = query(conn, sql)
        print(f"\n{title}\n{render(cols, rows)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
