# Benchmarks

Measured with `make benchmark` · macOS 27.2.1 on arm64, 10 cores · 08 Dec 2026.
Everything runs locally in Docker (Spark `local[4]`, Trino with a 2 GB limit).

## Simulator

| Generated | Time | Rate |
|---|---|---|
| 552,911 events (one simulated weekday) | 7.1 s | **77,875 events/s** |

## Lake ingest (the last replay, from Iceberg's snapshot history)

| Table | Rows landed | Commits | Time | Throughput |
|---|---|---|---|---|
| `lake.bronze.raw_events` | 3,919,384 | 8 | 7.8 min | **8,350 rows/s** |
| `lake.silver.events` | 3,896,627 | 8 | 8.0 min | **8,157 rows/s** |

Configured ceiling: 500,000 rows per 60 seconds commit = **8,333 rows/s**. A replay landing at that rate means the writers kept pace with their cap the whole time: the limit is configuration (one line in `config/pipeline.yaml`), not the machine.

## Queries through Trino (median of 5, after one warm-up)

| Query | Median | Best | Rows scanned |
|---|---|---|---|
| Count every event | **50 ms** | 49 ms | 3,896,627 |
| Aggregate all 9 days (full scan) | **90 ms** | 86 ms | 3,896,627 |
| Aggregate one day (partition pruning) | **52 ms** | 51 ms | 550,273 |
| One device, one hour (alert evidence) | **97 ms** | 93 ms | 381,587 |
| Read every alert (gold) | **53 ms** | 51 ms | 15 |

Rows scanned is what Trino actually read: one day reads a fraction of the lake because silver is partitioned by day, and Iceberg skips files whose min/max stats can't match. A single device's hour still reads most of its day: within a day, files aren't sorted by device or time, so their stats can't rule anything out. The next optimisation is an Iceberg sort order on `(src_host, event_time)` with smaller row groups.

## dbt: the daily build Airflow runs (2026-12-08)

**24.8 s** end to end for 47 nodes: 10 models and 37 tests (7.0 s of testing). Slowest models:

| Model | Seconds |
|---|---|
| `alerts` | 4.8 |
| `device_hourly_activity` | 2.6 |
| `device_baselines` | 1.7 |
| `training_admin_pairs` | 1.1 |
| `external_destinations_daily` | 1.0 |

## Console API (median of 5, includes the Trino round trip)

| Endpoint | What | Median | Payload |
|---|---|---|---|
| `/api/summary` | headline numbers | **546 ms** | 1.3 KB |
| `/api/alerts` | alert feed | **103 ms** | 9.3 KB |
| `/api/alerts/{id}` | alert drawer (evidence from silver) | **211 ms** | 5.2 KB |
| `/api/replay/2026-12-08` | replay: a whole day, minute by minute | **231 ms** | 327.9 KB |
| `/api/lateral` | lateral movement graphs | **512 ms** | 4.4 KB |
| `/api/heatmap` | heatmap: every device x hour | **434 ms** | 596.0 KB |
| `/api/pipeline` | pipeline health | **616 ms** | 62.4 KB |

Payloads are uncompressed JSON; the API gzips anything over 1 KB on the wire.
