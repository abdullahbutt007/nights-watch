"""Run one SQL statement against the lakehouse and print the result.

python -m nightswatch.lake.sql "SELECT event_type, count(*) FROM lake.silver.events GROUP BY 1"
make lake-sql Q="..."
"""

from __future__ import annotations

import sys

from ..stream.job import load_pipeline_config
from .catalog import lake_session


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    spark = lake_session(load_pipeline_config(), "nightswatch-lake-sql")
    spark.sql(" ".join(argv)).show(100, truncate=False)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
