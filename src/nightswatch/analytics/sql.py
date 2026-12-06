"""Run SQL on the lakehouse through Trino.

python -m nightswatch.analytics.sql "SELECT event_type, count(*) FROM lake.silver.events GROUP BY 1"
make trino-sql Q="..."
"""

from __future__ import annotations

import sys
import time

from .trino_client import connect, query, render


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    conn = connect()
    t0 = time.perf_counter()
    cols, rows = query(conn, " ".join(argv))
    print(render(cols, rows))
    print(f"{len(rows)} row(s) in {time.perf_counter() - t0:.2f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
