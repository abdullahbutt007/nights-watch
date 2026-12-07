"""Print the alerts, most serious first, with their plain-English summaries.

python -m nightswatch.evaluation.alerts [YYYY-MM-DD]      (make alerts [DAY=...])
"""

from __future__ import annotations

import sys
import textwrap

from ..analytics.trino_client import connect, query
from ..evaluation.load_truth import _q


def main(argv: list[str]) -> int:
    where = f"WHERE event_date = DATE {_q(argv[0])}" if argv else ""
    cols, rows = query(
        connect(),
        "SELECT severity, detector, entity, format_datetime(detected_at, 'MM-dd HH:mm') AS fired, summary "
        f"FROM lake.detections.alerts {where} ORDER BY severity_rank DESC, detected_at",
    )
    if not rows:
        print("No alerts.")
    for severity, detector, entity, fired, summary in rows:
        print(f"[{severity.upper():<8}] {fired}  {detector:<21} {entity}")
        print(textwrap.indent(textwrap.fill(summary, 100), "           "))
    print(f"\n{len(rows)} alert(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
