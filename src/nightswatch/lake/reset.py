"""Drop the lakehouse tables (data files included) so the next `make stream` rebuilds them from Kafka.

python -m nightswatch.lake.reset        (`make stream-reset` runs this for you)
"""

from __future__ import annotations

from ..stream.job import load_pipeline_config
from .catalog import lake_session
from .tables import ALL_TABLES


def main() -> int:
    spark = lake_session(load_pipeline_config(), "nightswatch-lake-reset")
    for table in ALL_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        print(f"dropped {table}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
