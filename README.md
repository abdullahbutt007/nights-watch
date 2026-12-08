# Night's Watch

[![CI](https://github.com/abdullahbutt007/nights-watch/actions/workflows/ci.yml/badge.svg)](https://github.com/abdullahbutt007/nights-watch/actions/workflows/ci.yml)

**A real-time security data platform.** Night's Watch ingests a continuous stream of security telemetry from a simulated 200-person company, cleans and stores it in a lakehouse, and runs behavioural anomaly detection on top to catch attacks as they happen.

**Result:** across two attack days hidden in nine days of telemetry (3.9M events), it catches **8 of 8 attacks with 0 false alarms**, most within minutes of them starting, and explains every alert in plain English. Scored honestly against a ground-truth answer key the detectors never see.

![The Night's Watch security console](docs/img/console-overview.webp)

> Status: **Stages 1–5 complete; Stage 6 (polish and launch) in progress.** Telemetry simulator with data contracts (1) → Spark Structured Streaming (2) → Iceberg lakehouse with exactly-once bronze and governed schema evolution (3) → Trino, a tested dbt gold layer and Airflow orchestration (4) → six detectors scored against ground truth (5) → a security console (6).

---

## Benchmarks

Measured on a MacBook Air M4 with everything running in Docker; full results and method in [docs/benchmarks.md](docs/benchmarks.md) (`make benchmark` regenerates them).

| Stage | Result |
|---|---|
| Simulator | **77.9k events/s** generated: a full weekday (553k events) in 7.1 s |
| Spark Structured Streaming | **~18k events/s** replaying a day-long backlog (Stage 2) |
| Lake ingest (bronze and silver) | 3.9M rows in ~8 min, **~8.3k rows/s**: exactly the configured ceiling (500k rows per 60 s commit), so the writers kept pace with their cap |
| Trino over the lake | **50–100 ms** for counts and aggregates over all 3.9M events; one day reads 550k rows instead of 3.9M (partition pruning) |
| dbt daily build | **24.8 s** for gold + six detectors: 10 models and 37 tests |
| Console API | **100–620 ms** per view, including the Trino round trip |

**Next optimisation, found by the benchmark:** looking up one device's hour still reads 382k rows (most of that day). Within a day, files aren't sorted by device or time, so Iceberg's min/max stats can't skip any. An Iceberg sort order on `(src_host, event_time)` with smaller row groups would let lookups like the alert drawer read a fraction of that.

## Cleaning up

`make uninstall` removes everything the project put on your machine (every container, data volume and Docker image, the virtualenv and generated data) and keeps the code. It lists what will go, with sizes, and deletes nothing until you type `yes`.

## The scenario

**Meridian Logistics** is a fictional UK logistics firm: 200 employees across Finance, Engineering, Sales, HR and Operations, each with a laptop, plus 16 servers (domain controller, file server, payroll, Git, CRM, VPN gateway, backups…).

Everyone behaves like real people: staggered start times, lunch dips, hybrid workers on the VPN, a few night owls, payroll traffic on Fridays, a nightly backup that moves hundreds of MB at 01:00. That normal behaviour is the **baseline**.

Then attacks are quietly injected into the stream:

| Attack | What it looks like in the data |
|---|---|
| `brute_force` | A low-and-slow password spray from one outside IP: 1–4 guesses a minute across 8 accounts; sometimes it gets in |
| `insider_exfil` | An employee reads files out of hours, including one other department's share, and drip-feeds them to an outside file-transfer site in 12–60 MB uploads, timed to hide under the backup window |
| `lateral_movement` | A compromised laptop probes a short hit list of 7–11 machines on SMB/RPC/RDP/SSH, a couple of attempts a minute, and tries harvested credentials over NTLM |
| `dns_beaconing` | Malware phones home every 2–5 minutes with jitter, through never-repeating subdomains of one domain |

The attacks are deliberately quiet: on 8 Dec, four attacks add up to 280 events among 553,000 normal ones.

Every attack writes a **ground-truth label** to its own topic. Detection never sees it; it exists so precision and recall can be measured honestly (Stage 5).

## Architecture

```
Simulator ──► Redpanda (Kafka API + Schema Registry) ──► Spark Structured Streaming ──► Iceberg lakehouse
 (data contracts,   │                                     (parse, enrich, dedup,         bronze · silver
  chaos, ground     └── DLQ (contract violations)          per-source watermarks)        (SeaweedFS S3, REST catalog)
  truth)                                                                                        │
                                                                                                ▼
                                   Airflow ──► dbt on Trino: gold layer ──► six detectors ──► alerts table
                                   (daily build, backfills,                                        │
                                    nightly maintenance)            answer key ──► scorecard        ▼
                                                                                   Security console (FastAPI + single-page app)
```

**Built:** all of the above. Planned for the rest of Stage 6: metrics for the pipeline itself (throughput, lag, latency), benchmarks, Terraform and a demo video.

## Quick start

Prerequisites: Docker Desktop (or OrbStack), Python 3.11+, `make`.

```bash
make setup      # create .venv and install dependencies
make up         # start Redpanda + Console, create topics
make demo       # stream a scripted day with one of each attack type
```

Open **http://localhost:8085** (Redpanda Console) to watch messages land, browse schemas and see consumer lag.

Other commands (`make help` lists them all):

| Command | What it does |
|---|---|
| `make simulate` | 8 simulated hours at 60× speed with random attacks |
| `make sample` | No Docker needed — writes a simulated day to `data/sample/*.jsonl` |
| `make bench` | Pushes a full simulated day into Redpanda as fast as possible |
| `make peek TOPIC=nw.raw.auth N=3` | Reads records back, decoded via the Schema Registry |
| `make test` / `make lint` | Test suite / Ruff |
| `make test-spark` | Full suite including Spark tests, inside the Spark container |
| `make stream-stop` / `make stream-reset` | Stop the job (resumable) / reprocess everything from scratch |
| `make batch` / `make trino-smoke` / `make trino-sql Q=...` | Start lakehouse + Trino / prove it / query it |
| `make gold` / `make gold DAY=…` / `make dbt-docs` | Build + test the gold layer / one day / docs and lineage |
| `make airflow` / `make airflow-gold DAY=…` / `make airflow-backfill FROM=… TO=…` / `make airflow-maintain` | Start Airflow (http://localhost:8080) / build a day / backfill a range / maintain the lake |
| `make console` | The security console on http://localhost:8600 |
| `make dataset` / `make detect` / `make alerts` / `make score` | 9-day story into Redpanda / run the detectors / show alerts / score them against the answer key |
| `make schemas` | Register every contract version (compatibility-checked); prove a breaking change is refused |
| `make demo-day2` | Day 2: new attacks + the firewall upgrade at noon (network contract v1 → v2) |
| `make lake-up` / `make lake-smoke` | Start the lakehouse / prove it works |
| `make lake-verify` / `make lake-explore` / `make lake-compact` / `make lake-sql Q=...` | Reconcile with Kafka / tour it / maintain it / query it |
| `make down` / `make reset` | Stop (keep data) / stop and wipe everything |

## Stage 2 — stream processing

```bash
make build      # once: builds the Spark image (~1 GB download the first time)
make stream     # starts the Spark job and follows its log (Ctrl+C stops following, not the job)
make demo       # in another terminal tab: stream a day of telemetry through it
make verify     # prove it: compares every raw event with the clean output
```

Spark UI while it runs: **http://localhost:4040** (Structured Streaming tab shows input rate, batch duration and state).

What the job does to every event, in one pass:

| Problem in the raw data | What Spark does |
|---|---|
| Confluent-framed Avro | Strips the 5-byte header, decodes with `from_avro` (permissive: undecodable → quarantine) |
| 4 timestamp formats | Detects the format **from the value itself**, converts all to UTC (local-time sources via `Europe/London`, so BST is handled) |
| `MERIDIAN\JTAYLOR`, `jtaylor@meridian.local`, `Jtaylor` | One canonical username: `jtaylor` |
| `fin-l042.meridian.local`, missing hostnames | Resolved from the **IP** via the asset inventory → `FIN-L042` |
| No context | Enriched with device type, owner, department, internal/external, known/unknown user |
| Duplicates | `dropDuplicatesWithinWatermark(event_id)` with RocksDB state |
| Late, out-of-order events | 20-minute event-time watermark; late events are kept, not dropped |
| Anything still untrustworthy | Routed to `nw.events.quarantine` with a `dq_error` reason |

### Verified result (full demo day)

`make verify` reads every raw event and every clean event and reconciles them record by record:

| | |
|---|---|
| Raw messages in | 551,773 |
| Duplicate deliveries (same `event_id` twice) | 2,685 |
| Distinct raw events | 549,088 |
| **Clean events out** | **549,088**, every distinct event exactly once |
| Late events (up to 15 min out of order) dropped | **0** of 11,105 |
| Quarantined | 0 |
| Timestamps normalised | epoch 314,063 · syslog 192,872 · naive local 36,048 · ISO 6,105 |

All seven checks pass: nothing missing, no duplicates, nothing invented, every timestamp parsed to UTC, every username and hostname canonical, and every internal IP resolved to a device.

### Performance (MacBook Air M4, Spark `local[4]`, 3 GB container)

| Scenario | Result |
|---|---|
| **Live**, demo at 120× speed | Keeps pace with ~2,300 events/s at peak, 5 s micro-batches |
| **Backlog replay**: a full day already in Kafka, processed from scratch | **551,773 events in under 30 s (~18k events/s)**, 0 dropped, 549,088 written, identical to the live run |
| Dedup state | ~58k ids live; peaks at ~220k during a backlog (per-source watermarks wait for the slowest topic), back to <1k once caught up |

Tuning that mattered: the quarantine query originally ran on the same 5 s trigger as the clean one and spent ~2.6 s per batch re-parsing the whole stream to find almost nothing. With the clean query at 4.7–4.9 s per 5 s batch, it was close to falling behind. Moving quarantine to a 60 s trigger and giving Spark a fourth core removed that contention.

### A bug found in production-style testing: backlog replay dropped data

The first live run was perfect. Then the job was restarted against a full day already sitting in Kafka (what you'd do after an outage) and **silently dropped tens of thousands of events as "late"**: `dropped late 73,385` in a single micro-batch.

**Why:** the four sources were unioned and *then* given one watermark. Spark reads each topic at the same per-batch rate, so the small topics (auth 6k, file 36k events) were read to the end of the day in the first batch. That dragged the shared watermark to 19:40, while network (315k) and DNS (193k) had only been read up to the morning, so everything still unread in them counted as late. In real time it never shows, because all sources advance together. It only bites on a backlog, which is exactly when you can least afford it.

**Fix:** a watermark on **each source before the union**, combined with Spark's `min` policy, so the overall watermark only advances as fast as the slowest source. A regression test reproduces the original failure (a fast and a slow file source, one watermark: data lost) and proves the fix (per-source watermarks: nothing lost).

The output contract is one wide event schema for all four sources (see `UNIFIED_FIELDS` in [`normalize.py`](src/nightswatch/stream/normalize.py)), so detection can ask "what did FIN-L042 do in the last hour?" against a single table.

## Stage 3: the lakehouse

```bash
make lake-up      # SeaweedFS (S3) + Iceberg REST catalog + `warehouse` bucket
make lake-smoke   # prove it end to end
```

| Component | Role |
|---|---|
| **SeaweedFS** (`chrislusf/seaweedfs`) | S3-compatible object storage holding every data and metadata file (UI: http://localhost:9333) |
| **Iceberg REST catalog** (`apache/iceberg-rest-fixture`) | Knows which tables exist and where each table's current metadata is; backed by SQLite on a volume |
| **Spark + Iceberg 1.10** | Reads and writes tables as `lake.<namespace>.<table>` |

### What lands in the lake

`make stream` now also runs three lakehouse writers, each committing once a minute:

| Table | Fed from | Partitioned by | How it's written |
|---|---|---|---|
| `lake.bronze.raw_events` | the 4 raw topics + the DLQ | `topic`, day of ingest | Iceberg streaming sink: **exactly-once** per checkpoint. The original Kafka bytes are untouched, plus their Kafka coordinates and Schema Registry id |
| `lake.silver.events` | `nw.events.clean` | day of event, `event_type` | `MERGE` on `event_id`, insert-only: **idempotent**, so a replay can never create a duplicate |
| `lake.silver.quarantine` | `nw.events.quarantine` | day processed | Iceberg streaming sink |

```bash
make lake-verify     # bronze/silver/quarantine reconciled against Kafka, record by record
make lake-explore    # table health, time travel, and a first look at what the data shows
make lake-compact    # compact small files, rewrite manifests, expire old snapshots
make lake-sql Q="SELECT event_type, count(*) FROM lake.silver.events GROUP BY 1"
```

These tools run in their own short-lived `spark-tools` container, so they never compete with the live job for memory.

### Verified result (full demo day)

`make lake-verify` reconciles every table against Kafka. **7/7 checks pass:**

| | Kafka | Lakehouse |
|---|---|---|
| Raw messages (auth, network, DNS, file, DLQ) | 552,328 | **552,328** in bronze, 0 duplicates, even across two stream restarts mid-load |
| Distinct clean events | 549,088 | **549,088** in silver: none missing, none extra, none duplicated |
| Quarantined | 0 | 0 |

Loading a full day's backlog took one commit per table: **bronze 192k rows in 5.9 s, silver 378k rows MERGEd in 10.8 s.** Compaction, run while the stream was writing, cut bronze from 25 files to 5 and silver from 14 to 4 (average file size ~5× larger), with row counts unchanged.

And the clean data already gives away two attacks to plain SQL (`make lake-explore`): one Sales laptop made **2,260 file reads (34 GB) between midnight and 5 am** across engineering, finance, HR and sales shares (everyone else: 2), and one external IP made **403 failed VPN logins in 13 minutes**. The quiet attacks need Stage 5.

### Two things the first run taught us

**1. A batch-size cap is a throughput ceiling.** The lake writers first inherited Stage 2's cap of 60,000 messages per micro-batch. At one batch a minute, that's a hard limit of 1,000 events/s, below the live peak of ~2,300/s. During the demo's busy hours the lake would have fallen further behind every minute, forever. `make lake-verify` caught it (bronze stuck at exact multiples of ~60k), and the lake now has its own cap of 500k per batch, 3.5× the live peak.

**2. Concurrent writers are normal, and Iceberg handles them.** Compaction and the live stream commit to the same tables. When both commit at once, one gets `CommitFailedException: branch main has changed`, re-reads the latest metadata and retries. That's optimistic concurrency working as designed (`commit.retry.num-retries` is raised for it), and the compaction above succeeded through several such retries. The tools log at ERROR so routine retries don't look like crashes.

`make lake-smoke` creates a throwaway table and checks, in order: create through the REST catalog, write and read back, day partitioning, files actually stored in S3, time travel to an earlier commit, schema evolution (new column, old rows read as null), `MERGE` as an idempotent upsert, rollback to an earlier snapshot, and that snapshot history is kept. **9/9 pass.**

### Schema evolution: a firewall upgrade, mid-day

On day 2 (`make demo-day2`), Meridian's firewall is upgraded at **12:00**. From then on every network flow also carries **`app_protocol`** (`https`, `smb`, `ssh`, `rdp`…), which is **version 2** of the network-flow contract. Everything before noon, and all of day 1, stays version 1. The pipeline handles both, side by side, for good:

| Layer | What changes |
|---|---|
| **Contracts** | `schemas/network_flow_v2.avsc` adds one optional field (default `null`). `make schemas` (run by `make up`) registers every version **oldest first**, checks each against the registry's **BACKWARD** compatibility rule, and then proves a breaking change (a new *required* field) is **refused**. Producers no longer register schemas themselves (`auto.register.schemas = false`). A version has to pass the gate before anything is written with it. |
| **Producer** | Each event carries the contract version it was written with, and is validated and serialised with *that* version. |
| **Spark** | Decodes every message with **the exact schema that wrote it**, looked up by the id in its 5-byte header, and projects all versions onto the latest field list. A v1 message gets `app_protocol = null`. An id the job doesn't know decodes to nulls and is quarantined, never guessed. |
| **Silver (Iceberg)** | On startup the job compares each table with the current contract and adds missing columns with `ALTER TABLE … ADD COLUMNS`. That's a metadata-only change: no file is rewritten, and every row written earlier reads `app_protocol` as `null`. |
| **Bronze** | Nothing. It stores raw bytes plus their schema id, which is exactly why it never needs migrating. |

Why decoding by id matters: Avro bytes aren't self-describing, so reading v1 bytes with the v2 schema runs past the end of the record (a test demonstrates the `EOFError`). This closes the Stage 2 "known limitation", which also applied to `make verify`; it now decodes by id too.

`make lake-verify` adds two checks: every silver network row is traced through its Kafka coordinates to its raw message in bronze (**lineage**), and `app_protocol` is present **if and only if** that message's writer was v2.

**Verified result (day 1 + day 2):**

| Check | Result |
|---|---|
| Registry | network v1 kept id 2, v2 registered as id 6; a breaking change (new required field) **rejected** |
| Spark at startup | `nw.raw.network-value decoding writer versions: v1 (id 2), v2 (id 6)`; silver and quarantine evolved with `ADD COLUMNS (app_protocol)`, with no data rewritten |
| Bronze | 439,518 raw network messages tagged id 2, 192,146 tagged id 6 |
| Silver | 628,605 network events: **437,404 written as v1, 191,201 as v2**; `app_protocol` present on exactly the v2 ones, **0 mismatches**, every row traced to its raw bytes |
| End to end | `make verify` 7/7 (1,103,611 raw → 1,098,263 clean, 5,348 duplicates removed); `make lake-verify` **9/9** |

(Numbers from the Stage 3 run, on the original two-day dataset.)

Why add the field at all? In that run, normal traffic after the upgrade was almost entirely `https`, `snmp` and `ssh`, while the (then much noisier) lateral-movement scan stood out as hundreds of `smb`, `msrpc` and `rdp` flows. Stage 5's detector deliberately doesn't depend on it, though: the column only exists after noon on 8 Dec, so lateral movement is detected by **port**, which works on both contract versions.

## Stage 4: analytics on the lakehouse

### Trino

```bash
make batch          # lakehouse + Trino, no Spark stream (lighter on memory)
make trino-smoke    # prove Trino reads exactly what Spark wrote
make trino-sql Q="SELECT app_protocol, count(*) FROM lake.silver.events GROUP BY 1"
```

Trino reads the **same Iceberg tables** Spark writes, through the same REST catalog and the same files in SeaweedFS, with nothing copied. The catalog is called `lake` in both engines, so SQL is identical in each. The smoke test checks that Trino sees the catalog, that a full scan agrees with the row counts Spark recorded in Iceberg metadata, that bronze's raw bytes and schema ids are intact, that time travel works (`FOR VERSION AS OF`), that the evolved `app_protocol` column is visible, and how long a full aggregate takes.

**Verified:** 8/8. Trino reads the same 1,098,263 silver rows Spark wrote (full scan = Iceberg metadata), bronze's schema ids intact (439,518 v1 / 192,146 v2), time travel to the first commit (59,997 rows), and the evolved column (191,201 rows). **An aggregate over every event takes 0.55 s.**

### dbt: the gold layer

```bash
make gold                     # seeds + all models + all tests
make gold DAY=2026-12-08      # rebuild one day (what Airflow runs)
make dbt-docs                 # docs + lineage graph at http://localhost:8580
```

| Model | Grain | What it answers |
|---|---|---|
| `device_hourly_activity` | device × hour | What did each device do, hour by hour? Volumes, internal/external destinations, ports, admin protocols (SMB/RDP/MSRPC), auth failures, file reads, DNS failures |
| `device_baselines` | device × hour-of-day × weekday/weekend | What's *normal* for this device at this time? Mean, std-dev and max of every measure |
| `peer_baselines` | department × hour-of-day × weekday/weekend | What's normal for the whole department? (fallback for devices with little history) |
| `user_daily_activity` | person × day | Logins, failures, file reads, **reads from other departments' shares**, off-hours reads |
| `external_destinations_daily` | outside IP × day | How many of our machines talked to it, bytes each way, its domain, whether it's new |
| `auth_failures_hourly` | source IP × hour | Failures, usernames tried, systems targeted, and whether the source then got in |

The asset inventory, staff directory and share ownership are dbt **seeds** (`lake.reference.*`), generated from the same company model the simulator uses.

**Tests:** a grain (uniqueness) test on every model; `not_null`, `accepted_values` and `relationships` (every device and user must exist in the reference data); and three reconciliation tests: every silver event from a Meridian device is counted **exactly once** in the hourly model, per-type counts add up to totals, and baselines are statistically sane.

**Verified:** the full build passes **42/42** (3 seeds, 6 models, 33 tests) in about 10 s. Re-running a single day on top of it (`make gold DAY=2026-12-08`) passes **31/31** in 11 s: the incremental merges replaced that day's rows, and the reconciliation tests confirm nothing was counted twice.

**Design decisions:**
- **Every model is safe to re-run.** The daily and hourly models are incremental `MERGE`s on their natural key, so rebuilding a day (Airflow retry, backfill) replaces rows and never duplicates them.
- **One day at a time:** with `run_date` set, the staging model reads only that day's slice of silver, so a daily build doesn't scan history.
- **Baselines on a dense grid:** every device × every hour, with silent hours counted as zero. Averaging only active hours would make "normal" look busier than it is, and blunt every anomaly score built on it.
- **`baseline_until`:** baselines can be computed from days before an attack only. Training on data that contains the attacks would teach the model they're normal. Stage 5 trains on the clean week (30 Nov–6 Dec) this way.
- **Staging is ephemeral** (inlined CTEs), so the catalog holds only things people should query.

### Airflow: orchestration

```bash
make airflow                                        # Airflow + batch stack, UI on http://localhost:8080
make airflow-gold DAY=2026-12-08                    # build one day through Airflow
make airflow-backfill FROM=2026-12-07 TO=2026-12-08  # rebuild a range, oldest first
make airflow-maintain                               # compact, expire, clean up, analyze
```

Airflow 3.3 (`standalone`) runs in its own container on the batch profile, with three DAGs in `airflow/dags`:

| DAG | Schedule | What it does |
|---|---|---|
| `nightswatch_gold_daily` | daily | Picks the day (a `run_date` param, or the scheduled day), asks Trino whether silver has data for it, **skips** the run if not, otherwise runs `dbt build` for that day only |
| `nightswatch_backfill` | on demand | Expands a date range, keeps only days that have silver data, then runs one **mapped task per day**, strictly one at a time and oldest first |
| `nightswatch_lake_maintenance` | 03:00 UTC | `optimize` (compaction), `expire_snapshots` (7 days kept), `remove_orphan_files` and `ANALYZE`, each fanned out over every table, all in Trino |

**Verified** on Airflow 3.3.2:
- **Gold daily:** `run_date=2026-12-08`, all three tasks green in 11 s, with dbt passing 31/31 inside Airflow's container.
- **Backfill:** 6–8 Dec. The plan dropped the empty 6th, then the 7th and 8th ran in order: 21 s, 0 failed tasks.
- **Maintenance:** 34 mapped SQL tasks (compact, expire and clean up 9 tables, then analyze 7) all green in 34 s.

**Design decisions:**
- **dbt in its own virtualenv inside the Airflow image.** dbt and Airflow pin overlapping libraries differently, so dbt is isolated and Airflow is installed against its official constraints file. The same pins are used in CI.
- **Dates come from params, not just the schedule.** The simulated days are ahead of the wall clock, so Airflow's built-in backfill (which walks the schedule) can't reach them. A param-driven range also lets you rebuild any slice after fixing a model.
- **An empty day is skipped, not failed.** A scheduled run before data lands shouldn't page anyone, and dbt never runs against nothing.
- **Backfill days run in sequence** (`max_active_tis_per_dagrun=1`): `external_destinations_daily` marks a destination as new by looking at earlier days, so day order matters. It also respects the single-writer catalog.
- **Maintenance moved from Spark to Trino.** The batch stack doesn't need Spark at all. Stage 3's `make lake-compact` is still there for when the stream is running.
- **The DAG logic is plain Python** (`nw_common.py`: date parsing, SQL, the dbt command), unit-tested without Airflow. A separate CI job installs Airflow 3.3.2 and checks that every DAG imports and keeps its shape. Before shipping, each DAG was also run end to end with `dag.test()` against a stubbed Trino.
- **Strict date parsing before anything reaches SQL or a shell:** a param like `2026-12-08'; DROP TABLE …` is rejected, and there's a test for it.

## Stage 5: catching the attacks

```bash
make reset && make up                  # start clean (wipes the old two-day dataset)
make dataset                           # 9 simulated days into Redpanda (~2 min)
make stream                            # Spark ingests all of it; Ctrl+C once it has caught up
make stream-stop && make airflow       # swap the stream for the batch stack
make gold FULL=1                       # gold layer + the six detectors
make alerts                            # what fired, most serious first
make score                             # mark the detectors' homework against the answer key
```

### The setup: a clean week, then two bad days

Detection needs to know what *normal* looks like, so the dataset is a nine-day story: a **clean training week** (Mon 30 Nov to Sun 6 Dec: five working days and a quiet weekend, no attacks) followed by the two attack days. Baselines and "what's normal" sets are learned **only** from the training week (`baseline_until`), and detectors only run on the days after it. Training on days that contain attacks would teach the system that attacks are normal.

The attacks were also made **quieter** before any detector was written, so a detector catching them actually means something. On 8 Dec the four attacks are 59, 80, 98 and 43 events hidden among 553,000 normal ones:

| Attack | Before | After |
|---|---|---|
| Password guessing | 15–45 guesses a minute at one account | A *spray*: 1–4 guesses a minute across 8 accounts |
| Insider | Every other department's share, 50–400 MB uploads every minute | One foreign share, a few files a minute, a 12–60 MB upload every 5–10 min |
| Lateral movement | 10–30 connections a minute to hundreds of machines | 0–3 a minute to a short hit list of 7–11 machines |
| Beaconing | A TXT lookup every 60 s | A lookup every 2–5 min with ±25% jitter, mostly ordinary A records |

The simulator's tests now pin "quiet" down as properties: never more than 4 guesses a minute, no single upload over 60 MB, a hit list of 11 machines at most, beacons minutes apart and jittered.

The normal traffic contains deliberate **red herrings**: the 01:00 backup moving hundreds of MB, `mon01` touching every machine every 5 minutes (which looks exactly like a scan), git pushes, Friday payroll traffic, night owls reading files after hours, typo'd passwords from home.

### Six detectors, one alerts table

Five rules, each aimed at a known technique, plus one generic statistical detector that doesn't know what it's looking for:

| Detector | Fires when | Why it ignores the red herrings |
|---|---|---|
| `password_spray` | An outside IP fails ≥ 5 logins across ≥ 3 accounts in a day. **Critical** if it then gets in | No innocent outside IP failed more than once an hour in training |
| `exfiltration` | A device sends ≥ 50 MB in a day to an outside address that ≤ 3 of our machines used in training | The backup is internal; popular services are used by dozens of machines |
| `unusual_share_access` | Someone reads ≥ 3 files from another department's share they never opened in training | Doesn't use out-of-hours reading on its own (night owls) |
| `lateral_movement` | A device reaches ≥ 3 machines on admin ports (SMB/RPC/RDP/SSH) it never reached in training | `mon01` uses SNMP, not admin ports; ports rather than `app_protocol`, which only exists after the noon upgrade |
| `dns_beaconing` | One device asks for ≥ 10 never-repeating names under one domain in a day | Real lookups repeat a handful of names; rhythm (gap regularity) sets the severity |
| `behaviour_anomaly` | A device-hour is ≥ 4 floored standard deviations above that device's own normal on **two or more** measures | Requires corroboration; floors stop "0 every night, then 1" from scoring infinity |

Every alert lands in `lake.detections.alerts` with a severity, the entities involved, when the evidence starts and ends, `detected_at` (the moment the threshold was crossed, i.e. when a streaming version of the rule would have fired), and a one-line explanation, for example:

> 51 failed logins against 8 accounts from outside address 104.187.39.237 in 19 min; it then logged in successfully as grobinson. Treat that account as compromised.

> SAL-L015 sent 216.6 MB in 5 uploads to upload.sharevault-transfer.io (52.201.212.199), an address none of our machines used in the training week. Its busiest hour of outside uploads in training was 1.7 MB.

The detectors run inside the daily Airflow build (gold, then detections) for that day only, so re-running a day replaces its alerts.

### Scoring against the answer key

The simulator records what it really did on the ground-truth topic. `make score` loads that into `lake.evaluation.ground_truth`, and the evaluation models match each alert to the attacks it was about (shared entity + overlapping time). They're tagged `evaluation` and **excluded from every production build**, and a test fails if any detector even mentions the answer key.

**Verified** on the full pipeline (simulator → Redpanda → Spark → Iceberg → Trino/dbt), identical to the DuckDB sandbox run:

| | |
|---|---|
| Attacks caught | **8 / 8** |
| Alerts | 15, all real: **0 false alarms** over 2 days |
| Median time to detect | ~3 min after the attack started (Trino's `approx_percentile`; 2.3 interpolated) |
| Slowest | 38.9 min (the slower beacon: 10 distinct names at ~4.4 min apart) |

| Attack | Caught by | Severity | Minutes to detect |
|---|---|---|---|
| 7 Dec insider (hidden under the 01:00 backup) | exfiltration, unusual_share_access, behaviour_anomaly | critical | 0.3 |
| 7 Dec password spray (succeeded) | password_spray | critical | 1.3 |
| 7 Dec lateral movement | lateral_movement, behaviour_anomaly | critical | 0.3 |
| 7 Dec DNS beaconing | dns_beaconing | high | 27.3 |
| 8 Dec insider | exfiltration, unusual_share_access, behaviour_anomaly | critical | 12.8 |
| 8 Dec password spray | password_spray | high | 3.2 |
| 8 Dec DNS beaconing | dns_beaconing | high | 38.9 |
| 8 Dec lateral movement (after the noon upgrade) | lateral_movement, behaviour_anomaly | high | 1.4 |

Two bugs the real run caught that the sandbox didn't: the two tests *on* the answer-key source weren't covered by the `evaluation` tag (models were, source tests weren't), so a production build tried to read a schema that only `make score` creates; and Trino renders doubles as text in scientific notation ("3.524E2 MB"), so every number in a summary now goes through `format('%.1f', …)`.

Every attack was caught by at least one rule, and the insiders and Day 1's lateral movement by two or three detectors at once (defence in depth).

### The honest part

A perfect score on simulated data says as much about the simulation as the detectors. Real companies are messier: people *do* legitimately open other teams' shares, and new SaaS tools appear daily. So the useful results are the trade-offs:

**Sensitivity of the generic detector** (false alarms over the 2 scored days):

| `behaviour_anomaly` rule | Real alerts | False alarms | Detector precision | Whole-system precision |
|---|---|---|---|---|
| **2 measures ≥ 4σ (shipped)** | 5 | **0** | 1.00 | 1.00 |
| 2 measures ≥ 2σ | 7 | 3 | 0.70 | 0.85 |
| any 1 measure ≥ 4σ | 7 | 27 | 0.21 | 0.39 |
| any 1 measure ≥ 3σ | 7 | 96 | 0.07 | 0.15 |

(Whole-system precision includes the other five detectors' alerts, which are all real.)

Trusting any single unusual number buries 7 real hits under 96 false ones; requiring two measures to agree removes the noise at the cost of two marginal hits. On its own the statistical detector catches 4 of 8 attacks (both insiders, both bursts of lateral probing at their noisiest); the rules catch the rest. That's the case for running both.

**What would get through:** a spray of one guess per account per hour from rotating IPs; exfiltration under 50 MB a day, or to a popular cloud storage service; beaconing through a popular domain (domain fronting); lateral movement along paths the device already uses. Each has a known counter (cross-IP correlation, per-user upload baselines, JA3/SNI analysis, graph-based peer analysis) and is the next thing to build.

**How it was built:** every threshold was checked against the clean week before it was written down (for example: the most any innocent device sent to one outside address in nine days was 2.8 MB; insiders sent 216 and 352 MB). The dbt models were then run end to end on a DuckDB copy of the lake before touching Trino, to validate the logic, the thresholds and the scorecard in seconds.

## Stage 6: the security console

```bash
make airflow        # (or make batch) Trino must be up
make console        # http://localhost:8600
```

A small read-only **FastAPI** service over the lakehouse (every endpoint is a query through Trino) and a hand-built single-page app on top, with charts in ECharts (vendored, so it works offline). No framework, no build step (`src/nightswatch/console`).

| View | What it does |
|---|---|
| **Overview** | Headline numbers, the alert feed (filter by severity and day), when each attack was caught, and how each detector performed |
| **Alert drawer** | Click any alert: the summary, when the evidence started, when the detector fired, activity minute by minute, and **the actual log lines from silver** the detector saw. Lateral-movement alerts also get a graph of every machine reached |
| **Replay** | Press play and an attack day unfolds minute by minute: traffic by source, attacks lighting up as they start, a marker where each alert fires, and a live alert feed |
| **Lateral movement** | An interactive graph per incident: the compromised device, every machine it probed on admin ports, the ones it **logged into**, and the machines it normally uses |
| **Heatmap** | Every device × every hour for nine days (~46k cells): the office-hours rhythm, the quiet weekend, and alerts glowing where they fired. Zoom into any day; click a ring to open its alert |
| **Pipeline** | Bronze → silver counts, dead letters and quarantine, events per hour by source, the live v1 → v2 contract switch, and Iceberg's own file and snapshot metadata |

![Clicking an alert: the evidence behind it, straight from silver](docs/img/console-drawer.webp)

![Replaying 8 December: attacks light up, alerts fire](docs/img/console-replay.webp)

![Lateral movement: the compromised laptop and every machine it reached](docs/img/console-lateral.webp)

![Nine days, every device, every hour](docs/img/console-heatmap.webp)

**Engineering notes:**
- **Safe SQL:** every input is validated before it's used (days as `YYYY-MM-DD`, alert ids as hex), and every value read back from the lake and reused in a query is quoted. Tests try injection through both.
- **One connection per worker thread:** the browser loads several views at once and FastAPI serves them in parallel, so a single shared connection broke under concurrent requests. Found while building it.
- **Compact payloads:** the heatmap's 46k cells go out as `[hour, device, events]` triples with gzip: **5.5 MB → 153 KB**.
- **"Unknown" is never shown as 0:** a missing table reads "–"; an empty quarantine reads "0" and says why.
- An earlier version was a Streamlit app. It was replaced because Streamlit's page-reload model couldn't do drill-downs, replay or a draggable graph.

![Pipeline: from raw bytes to clean events, and the live contract switch](docs/img/console-pipeline.webp)

On the real run, the pipeline view showed bronze 3,919,384 → silver 3,896,627: the gap is 3,820 dead-lettered messages plus the duplicates the chaos layer injects. The quarantine table is empty because malformed messages never reach Spark: the producers' contract checks dead-letter them first. Showing that as "0" (not "unknown") and saying why is covered by a test.

### Fixed along the way: a 33-minute quarantine backlog

Replaying nine days showed the quarantine query taking 33 minutes to catch up while the clean stream finished in a few. Both read every raw event with the same 60k-per-topic cap, but the quarantine query triggers every 60 s and the clean one every 5 s, so it had **one twelfth** of the throughput. Live traffic never noticed, but a backlog did. The quarantine query now has its own cap, scaled to its trigger, and `tests/test_config.py` asserts that it can always keep pace with the clean stream.

## Topics

| Topic | Partitions | Key | Contents |
|---|---|---|---|
| `nw.raw.auth` | 6 | device / source IP | Domain controller, VPN and SSH bastion logins |
| `nw.raw.network` | 6 | device / source IP | Firewall flow summaries |
| `nw.raw.dns` | 6 | device / client IP | DNS resolver queries |
| `nw.raw.file` | 6 | device | File-server audit log |
| `nw.ground_truth.attacks` | 1 | attack id | Labels for injected attacks (kept forever) |
| `nw.dlq` | 1 | device | Records that broke their schema contract, with the reason in a header |
| `nw.events.clean` | 6 | device | Stage 2 output: normalised, enriched, deduplicated events (JSON) |
| `nw.events.quarantine` | 1 | source topic | Stage 2 rejects, with `dq_error` |

Keys are the device, so every event from one machine lands on the same partition **in order** — which per-device behavioural baselines rely on.

## Data contracts

Each raw stream has an Avro schema in [`schemas/`](schemas/), registered in the Schema Registry on first produce. The producer validates every record against its contract **before** sending: anything that fails goes to `nw.dlq` instead of poisoning the topic.

The raw data is deliberately messy, because real telemetry is:

| Problem | Example | Handled in |
|---|---|---|
| 4 timestamp formats | ISO+offset, epoch millis, `Dec  7 08:03:12` (no year/zone), naive local | Stage 2 |
| Inconsistent identities | `MERIDIAN\JTAYLOR`, `jtaylor@meridian.local`, `Jtaylor` | Stage 2 |
| Inconsistent / missing hostnames | `FIN-L042`, `fin-l042.meridian.local`, null | Stage 2 |
| Late, out-of-order events | ~2 % delivered 1–15 minutes late | Stage 2 (watermarks) |
| Duplicates | ~0.5 % delivered twice with the same `event_id` | Stage 2 (dedup) |
| Contract violations | ~0.1 % with wrong types / missing fields | Stage 1 (DLQ) |

All rates are configurable in [`config/simulation.yaml`](config/simulation.yaml).

## Volume

One simulated weekday ≈ **557,000 events** (network 57 %, DNS 35 %, file 6 %, auth 1 %). Peak load is ~1,500 events per simulated minute, so:

- `--speed 60` (1 sim-minute per second) → ~1,500 events/s at peak
- `--speed 0` → as fast as the producer can go (`make bench`)
- `--rate-scale 5` → five times the traffic for load testing

## Design decisions

- **Redpanda over Apache Kafka:** same Kafka API and client libraries, a single binary with a built-in Schema Registry, and far lighter on a laptop. Swapping to Kafka is a config change.
- **Avro + Schema Registry:** compact binary encoding, enforced contracts and managed schema evolution, all of which matter once a new log type appears (Stage 3).
- **Validate before produce, with a DLQ:** a bad record should never block or corrupt the stream, and nothing is silently dropped. Each rejection is kept with its reason so it can be replayed.
- **Idempotent producer, `acks=all`:** retries can't create duplicates, so any duplicates downstream are genuine upstream duplicates, which is exactly what Stage 2 must handle.
- **Keyed by device:** preserves per-device ordering across partitions.
- **Deterministic seed:** the same seed produces the same company and the same day, which makes tests and demos reproducible.
- **Ports bound to 127.0.0.1 only, and clients say `127.0.0.1`, not `localhost`:** nothing is reachable from other devices on the network. macOS resolves `localhost` to IPv6 `::1` first, and these ports are IPv4-only, so using `localhost` made clients fail on IPv6 before falling back. The producer retried its way through, but a consumer asking for offsets with a short timeout failed outright. The broker also *advertises* `127.0.0.1`, so reconnections don't hit the same detour.
- **Ground truth on its own topic:** evaluation data is kept physically separate from detection inputs.

**Stage 2**

- **Pure transformation functions, tested in batch:** `normalize.py` is DataFrame-in, DataFrame-out, so the same code runs in the stream and in unit tests. A separate test runs the real streaming path (file source → watermark → dedup) across multiple micro-batches.
- **Detect timestamp format from the value, not the source name:** if a source changes its format, nothing breaks. Unknown formats are quarantined rather than guessed.
- **Syslog has no year:** in production you'd infer it from ingest time (handling the December → January rollover). Here simulated time ≠ wall-clock time, so the year is pinned in `config/pipeline.yaml`, a deliberate, documented trade-off.
- **IP before hostname:** hostnames are missing ~40% of the time and inconsistently formatted. The IP, checked against the asset inventory, is the reliable identity.
- **Reference data as broadcast joins:** ~280 assets and 200 users is tiny, so every executor gets a copy and the stream never shuffles for enrichment. In a real company this would come from a CMDB or HR feed. Here it's exported from the simulator's company model (fixed company seed, so it matches every run).
- **Watermark = 20 min, per source:** the simulator delivers events up to 15 minutes late. The watermark sits above that, so nothing legitimate is dropped (verified: 0 of 11,105 late events lost), while dedup state stays bounded (~58k ids at peak, flat over time). It's applied per source, not once after the union; see the backlog bug above.
- **RocksDB state store:** dedup state lives off the JVM heap, which is the production choice when state grows.
- **Two queries (clean, quarantine), not one:** each has its own checkpoint and can fail or restart independently. The cost is that both read and parse the full stream. The first live run showed it isn't negligible: the quarantine query spent ~2.6 s per 5-second batch to find almost nothing, competing with the clean query, which was running at 4.7–4.9 s per 5 s batch. So quarantine now runs every **60 s** (rejects aren't urgent, and bigger batches amortise Spark's fixed per-batch cost), and Spark gets 4 cores instead of 3.
- **Delivery guarantee:** Kafka → Spark is exactly-once via checkpointed offsets. Spark → Kafka is at-least-once (a crash mid-batch can re-send), which is why every event carries a stable `event_id` and downstream writes are idempotent (Stage 3's silver `MERGE`).
- ~~**Known limitation:** the Avro schema ID in each message is ignored.~~ Fixed in Stage 3: every message is decoded with its writer schema, looked up by id (see *Schema evolution*).

**Stage 3**

- **SeaweedFS, not MinIO:** MinIO's community edition stopped shipping images and binaries in October 2025 and has since been archived, so `docker pull minio/minio` no longer works and it gets no security fixes. SeaweedFS is actively maintained, S3-compatible and light enough for a laptop.
- **A REST catalog, not a Hadoop/filesystem catalog:** the REST protocol is what Spark, Trino, Flink and PyIceberg all speak, so Stage 4's Trino reads the same tables with no extra setup. Commits are atomic in the catalog, not reliant on S3 rename semantics.
- **One list of JVM dependencies:** Kafka, Avro, Iceberg and the AWS bundle are declared once (`SPARK_PACKAGES` in the Dockerfile) and resolved at build time, so the containers start offline and versions can't drift between the job and the tools.
- **Don't race the catalog:** the REST catalog is a JVM that takes a few seconds to start, so every Spark entry point waits for `/v1/config` before connecting instead of crashing.
- **The lake is fed from Kafka, not from inside the Stage 2 query:** the clean stream keeps its 5-second latency for live consumers, while the lake commits once a minute, which means 12× fewer snapshots and bigger files. Either side can be stopped, replayed or rebuilt without touching the other.
- **Bronze keeps the raw bytes, not decoded rows:** if a parsing bug is found next month, silver can be rebuilt from bronze with the fixed code. Decoding at landing time would bake the bug in. Each row keeps its Schema Registry id, so a future reader knows which contract version wrote it.
- **Two different exactly-once mechanisms:** bronze and quarantine use Iceberg's streaming sink, which records each micro-batch's epoch in the snapshot and skips a batch it has already committed. Silver reads a topic that is itself at-least-once (Stage 2 → Kafka), so it needs more than that: an insert-only `MERGE` keyed on `event_id`. Matching on `event_time` too (it never changes for an event), plus the batch's time range, lets Iceberg touch only the day partitions involved. Spark turns an insert-only `MERGE` into an anti-join and an append, so no existing files are rewritten.
- **Partitioning follows the questions asked:** silver by event day and type, because detection asks "what happened on day X" and "show me network events". Bronze by topic and ingest day, because replays ask "re-read topic Y since Z".
- **Small files are expected, and handled:** a commit every minute across several partitions creates many small files. `make lake-compact` merges them into large ones and expires old snapshots; Airflow's nightly maintenance DAG now does the same through Trino (Stage 4).
- **Schema-first, not producer-first:** the registry is the gate, and a contract version is registered (and compatibility-checked) before any producer can use it. That also means a consumer started after `make schemas` already knows every version it will see. The registry is read once at startup, so a version registered while the job runs is quarantined until the next restart. That's a deliberate, safe failure mode rather than a silent misread.
- **New fields go at the end, everywhere:** that's where Iceberg places a column added to an existing table, so a freshly created table and an evolved one have identical layouts, and silver's insert-only `MERGE` lines up by name either way.
- **The catalog's SQLite backend is single-writer, and it took two attempts to configure:** the first `dbt build` (4 threads) failed with `SQLITE_BUSY`, because two namespaces were created at once and SQLite allows one writer at a time. The first fix, WAL mode plus a busy timeout, made it *worse*: the errors became `SQLITE_BUSY_SNAPSHOT`, which only exists in WAL mode. A pooled connection holding an old read snapshot can't upgrade to a write after another connection has written, and no timeout helps. It failed even with one dbt thread, because Trino makes several catalog calls per statement. The working configuration is the classic rollback journal (`journal_mode=DELETE`, stated explicitly because WAL sticks to the file) with a 30 s `busy_timeout`, so a second writer waits instead of failing, plus dbt on one thread for margin. Reading the catalog's own logs, rather than guessing, is what found it. A third problem surfaced on the first re-run: dbt reloading a seed hung forever. The catalog keeps a pool of two connections, and the table drop on one was waiting on a lock held by the other, so it was waiting on itself. Capping the pool at one connection (`CATALOG_CLIENTS=1`) serialises every catalog call and fixed it. Daily runs also skip the seeds now, since the reference data doesn't change day to day. In production the catalog would sit on Postgres, or be a managed catalog such as Polaris or Glue.
- **Two engines, one copy of the data:** Spark writes and Trino reads the same Iceberg tables through the same catalog. That's the point of an open table format: no exports, no second warehouse, and both engines agree on every row (checked).
- **Profiles instead of "run everything":** the streaming stack (Spark: 4 GB) and the batch stack (Trino, and later Airflow) share the lakehouse but don't need to run together, which keeps the project comfortable on a 16 GB laptop.
- **Credentials:** the S3 key in `docker/seaweedfs/s3.json` and `docker-compose.yml` is a fixed, local-only development credential for a service bound to `127.0.0.1`. It isn't a secret and isn't used anywhere else.

## Roadmap

| Stage | Focus | Status |
|---|---|---|
| 1 | Simulator, Redpanda, Avro contracts, DLQ, ground truth | Done |
| 2 | Spark Structured Streaming: parsing, normalisation, enrichment, watermarks, dedup | Done |
| 3 | Iceberg lakehouse on SeaweedFS: bronze/silver, partitioning, idempotent writes, time travel, compaction, schema evolution | Done |
| 4 | Trino; dbt models + tests (gold layer); Airflow orchestration and backfills | Done |
| 5 | Quieter attacks, a clean training week, six detectors, plain-English alerts, scored against ground truth | Done |
| 6 | Security console and quarantine throughput fix (done); pipeline metrics, benchmarks, Terraform, demo, launch | In progress |

## Project layout

```
config/simulation.yaml      every simulation knob
config/pipeline.yaml        stream-processing settings (watermark, trigger, timezone…)
config/analytics.yaml       Trino connection (Stage 4)
docker/spark/               Spark 3.5 image with Kafka, Avro and Iceberg jars baked in
docker/seaweedfs/           S3 identity for local object storage
docker/trino/catalog/       Trino's Iceberg catalog (same REST catalog + S3 as Spark)
scenarios/                  demo.yaml (scripted attacks), quiet.yaml (no attacks)
schemas/*.avsc              Avro data contracts
scripts/create_topics.sh    topic creation (run by the topic-init container)
src/nightswatch/simulator/  company, behaviour, attacks, chaos, sinks, engine, CLI, reference export
src/nightswatch/stream/     normalize.py (transformations), decode.py (decode by writer schema), job.py
src/nightswatch/lake/       catalog.py, tables.py (definitions), writers.py (bronze/silver streaming),
                            smoke, verify, explore, maintain (compaction), sql, reset
src/nightswatch/tools/      peek, verify_stage2 (raw vs clean proof), schemas (contract governance)
src/nightswatch/analytics/  Trino client, SQL runner, Trino smoke test
dbt/                        gold layer: seeds, staging, 6 gold models, tests, docs
airflow/dags/               gold_daily, backfill, lake_maintenance DAGs + nw_common.py (tested helpers)
dbt/models/detections/      Stage 5: training sets, six detectors, the alerts table
dbt/models/evaluation/      Stage 5: answer key matching, per-attack and per-detector scorecards
src/nightswatch/evaluation/ load the answer key, print alerts, print the scorecard
src/nightswatch/console/    Stage 6: the security console (FastAPI over Trino + a single-page app)
docker/airflow/             Airflow 3.3 image: Trino provider + dbt-trino in its own venv
tests/                      pytest suite (Spark tests run in the container: make test-spark)
.github/workflows/ci.yml    GitHub Actions: lint, full test suite incl. Spark, dbt parse, Airflow DAG checks
```
