# Study guide — Real-time Energy Consumption Monitoring

Read this before the discussion. **Everyone** must be able to explain the whole pipeline in 2 minutes
(section 1), the concepts (section 3), and *their own files* in detail (section 5).

---

## 1. The pipeline in plain language

> Smart meters in 8 buildings report every hour how much power each device used. A **Python producer**
> sends these readings to **Kafka** (topic `energy-raw`). The data is dirty, so **NiFi** reads it, checks
> it, fixes formats and units, removes duplicates and adds useful fields, then writes good readings to
> `energy-clean` and bad ones (with the reason) to `energy-rejected`. **Spark Structured Streaming** reads
> `energy-clean` in real time and computes four things every 5 seconds: energy per hour (peak hours),
> energy per device, spikes compared with each device's normal level, and solar vs grid. Results go to
> **PostgreSQL** tables, and alerts also go back into Kafka (`energy-alerts`). Afterwards we use Spark Core,
> Spark SQL and matplotlib on the stored history for the report.

```
 meters ─► producer ─► Kafka energy-raw ─► NiFi ETL ─► Kafka energy-clean ─► Spark ─► PostgreSQL
                                             └─► energy-rejected            └─► Kafka energy-alerts
```

### The dataset
`data/energy_consumption_raw.csv` — 3 559 rows, 8 sites (SITE-001…008: 4 homes, 2 office buildings,
2 factories in Cairo, Giza, Alexandria, Mansoura, Tanta, Port Said), 3 metered devices per site, **one
reading per device per hour**, 1–6 Nov 2026, times in Cairo local time (UTC+2). It is deliberately dirty:

| Dirt | Example | Fixed where |
|---|---|---|
| 6 timestamp formats | `2026-11-01 00:00:00`, `01/11/2026 00:00`, `11/01/2026 01:00 AM`, `2026/11/01 00:00`, `2026-11-01T20:00:00+02:00`, `1793484000` | NiFi 2 |
| upper/lower case, spaces | `site-005`, `HOME`, `Cairo `, `" 222.7 "` | NiFi 3 |
| device name variants | `A/C`, `Air Conditioner`, `Fridge`, `Refrigrator`, `Lift`, `Ind. Motor` | NiFi 4 |
| W vs kW vs "watt", Wh vs kWh | `8.0 W`, `0.142 kW`, `3.0 watt` | NiFi 9 |
| Watts labelled as kW | `3.000 kW` while energy counter says `0.0030 kWh` | NiFi 5 |
| missing / junk values | `""`, `N/A`, `NaN`, `null`, `-` | NiFi 6 (power) / 9 (others) |
| negative, impossible values | `-19.6 W`, `99999.0 W` sentinel | NiFi 6 |
| duplicated readings | 103 rows with a repeated `reading_id` | NiFi 7 |
| voltage decimal lost | `2246.6` V (= 224.66) | NiFi 9 |
| out-of-order rows | ~46 copies of a reading placed days *earlier* in the file | producer `--order time` |

---

## 2. File-by-file walkthrough

### Step 1 — `producer/kafka_producer.py`
* Two sources: `--source csv` (default, replays the dataset) and `--source sim` (generates new readings with
  the same columns: daily load curve, evening lights peak, afternoon AC peak, fridge cycles, solar bell
  curve 06–18 h, 220/380 V with rare sags/surges, plus the same kinds of dirt).
* Every message = one reading as JSON, values kept as the **original strings** (cleaning is NiFi's job).
* `KafkaProducer(value_serializer=lambda x: json.dumps(x).encode('utf-8'), key_serializer=...)` — course
  style. **Key = site_id** → all readings of one site go to the same partition, in order.
* Pacing: 24 messages = 1 simulated hour; `--speed 3600` → 1 simulated hour per real second.
* `--inject-spikes 0.02`: 2 % of readings get 2–3× power and are logged to `output/injected_spikes.csv`
  so we can measure detection.
* `--order time` (default) sorts by `reading_id` because the file has copies of readings placed days too
  early; `--order file` keeps the file order (use it to *demonstrate* the watermark dropping late data).
* `--to-csv PATH --days N` writes simulated history in the raw format.

### Kafka — `scripts/create_topics.sh`
4 topics: `energy-raw` (3 partitions), `energy-clean` (3), `energy-rejected` (1), `energy-alerts` (1),
replication factor 1 (one broker). KRaft mode: no ZooKeeper; the broker is also the controller
(`--standalone` format).

### Steps 2–3 — NiFi (`nifi/`)
See `nifi/README_NIFI.md` for every processor. In one sentence each:
1. **ConsumeKafka** reads `energy-raw` as group `nifi-etl`, many messages → one FlowFile of records.
2. **UpdateRecord** converts each of the 6 timestamp formats to ISO-8601 UTC (Expression Language).
3. **UpdateRecord** trims spaces and fixes case (RecordPath functions).
4. **LookupRecord** maps device-name variants to one canonical name using a dictionary service.
5. **QueryRecord** relabels Watts-sent-as-kW by cross-checking the energy counter.
6. **QueryRecord** validates with SQL: `valid` → continue, `invalid` → `energy-rejected` + reason.
7. **DeduplicateRecord** drops a `reading_id` already seen (map cache) → `energy-rejected`.
8. **UpdateRecord** adds `hour_of_day`, `day_of_week` in Cairo time.
9. **QueryRecord** converts units, rounds, canonical names, `voltage_status`, `net_grid_kw`, `is_peak_hour`.
10. **PublishKafka** writes each record as one message to `energy-clean`, key = `site_id`.

### Steps 4–5 — `streaming/common.py` and `streaming/energy_analytics.py`
* `get_spark()`: `local[*]`, `spark.jars.packages` (Kafka connector + kafka-clients + PostgreSQL JDBC),
  session time zone `Africa/Cairo`, 4 shuffle partitions, `setLogLevel('WARN')`.
* `CLEAN_SCHEMA = StructType().add(...)` — must match the NiFi output.
* `read_clean_stream()`: `readStream.format("kafka")` → `from_json(col("value").cast("string"), schema)` →
  `to_timestamp` → `withWatermark("event_time", "10 minutes")`.
* 4 queries, each with its own `checkpointLocation`, trigger every 5 s, `foreachBatch` = print + store:

| Query | Streaming logic | Output mode | Table |
|---|---|---|---|
| `peak` | `groupBy(window(event_time,"1 hour"), site_id)` → sum kWh, avg/max kW; then rank hours per site/day | update | `hourly_consumption` |
| `devices` | `groupBy(window(event_time,"3 hours","1 hour"), site_id, device_name)` → kWh, avg kW, % of site | update | `device_consumption` |
| `spikes` | each reading vs **median of the same device at the same hour on the previous 7 days**; spike if `> 1.8×` and `≥ +0.1 kW`; voltage outside 207–253 V (380 V factories: 342–418 V) | append | `readings_clean`, `spike_alerts`, Kafka `energy-alerts` |
| `renewable` | `groupBy(window(event_time,"1 hour"), site_id)` → consumption, solar (max per site-hour), net grid, % renewable | update | `renewable_summary` |

Why **same hour of day** for the baseline? An AC at 15:00 normally uses 100× more than at 03:00; comparing
with the last few hours would flag every morning start-up. Why **median**? One old spike in the history
doesn't move it. Why **day 1 has no alerts**? There is no history yet (warm-up).

Why a 3-hour sliding window for devices (the plan said 15 min / 5 min)? Our readings are **hourly**: a
15-minute window would contain exactly one reading per device, so a breakdown over it is meaningless. Change
`DEVICE_WINDOW` / `DEVICE_SLIDE` at the top of the file for minute-level data.

### Step 6 — `db/schema.sql`, `db/queries.sql`, `upsert()` in `common.py`
* 5 tables with primary keys, indexes on time and site; 5 views for the report.
* Writes: `df.write.jdbc(..., mode="append")` into a **staging** table, then
  `INSERT … SELECT … ON CONFLICT (pk) DO UPDATE` (aggregates) or `DO NOTHING` (readings, alerts) via psycopg2.

### Batch — `batch/`
* `scripts/export_history.sh` → `data/clean_history.csv` (from `readings_clean`).
* `rdd_analysis.py`: `textFile → filter → map → reduceByKey → sortBy`; comments mark narrow/wide;
  `toDebugString()` shows the stage boundaries.
* `dataframe_sql_analysis.py`: explicit schema, `createOrReplaceTempView`, SQL with `RANK() OVER`,
  `percentile_approx`; DataFrame API `groupBy/agg` + window function.
* `report_charts.py`: 4 PNG charts from PostgreSQL.

---

## 3. Key concepts (short, exam-style)

| Concept | Meaning in our project |
|---|---|
| **Topic** | A named stream of messages (`energy-raw`). Producers write, consumers read; messages are kept (retention), not deleted when read. |
| **Partition** | A topic is split into ordered logs. Order is guaranteed only *within* a partition. Partitions = parallelism. |
| **Key** | Decides the partition (`hash(key) % partitions`). Key = `site_id` → a site's readings stay in order. 8 keys on 3 partitions → uneven split (2661/448/450). |
| **Offset** | Position of a message in a partition (0, 1, 2…). A consumer remembers "I've read up to offset N". |
| **Consumer group** | Consumers sharing a `group.id` split the partitions between them; each group has its own offsets. NiFi = `nifi-etl`; Spark tracks offsets in its checkpoint. |
| **KRaft** | Kafka 4 keeps its metadata in its own Raft quorum — no ZooKeeper. |
| **FlowFile** | NiFi's unit of data: content (here: many JSON records) + attributes (e.g. `avro.schema`). |
| **Processor** | A box on the NiFi canvas that does one job (ConsumeKafka, QueryRecord…). Relationships (`success`, `failure`, `valid`…) are its exits. |
| **Controller service** | Shared configuration/resource used by processors: Kafka connection, JSON reader/writer, lookup dictionary, cache. |
| **Record reader/writer + schema** | Let processors treat content as typed records instead of bytes. Raw schema: 17 strings. Clean schema: doubles, int, boolean. |
| **Provenance** | NiFi's history of every FlowFile event (receive, modify, route, send) with content before/after. |
| **Back-pressure** | A connection queue has limits (10 000 FlowFiles / 1 GB); when full, the upstream processor pauses. |
| **DataFrame** | Distributed table with a schema; Spark optimizes it (Catalyst) — unlike raw RDDs. |
| **Structured Streaming / micro-batch** | The stream is an unbounded table; every trigger (5 s) Spark processes the new rows as a small batch. |
| **Window** | Group by time: tumbling (`1 hour`) — each event in 1 window; sliding (`3 hours`, every `1 hour`) — each event in 3 windows. |
| **Event time vs processing time** | `event_time` = when the meter measured; processing time = when Spark saw it. We window on event time. |
| **Watermark** | "Max event time seen − 10 min". Windows older than that are final: state is dropped, and later data for them is ignored. |
| **Output modes** | *append*: only new final rows; *update*: rows that changed this batch; *complete*: the whole result table every batch. |
| **Checkpoint** | Folder with offsets read + aggregation state; after a restart the query continues exactly where it stopped. |
| **foreachBatch** | Gives each micro-batch as a normal DataFrame → we can use any batch sink (JDBC, Kafka batch write) and batch-only ops (rank). |
| **JDBC** | Java DB connection standard; Spark's `df.write.jdbc` uses the PostgreSQL JDBC driver. |
| **Upsert** | Insert, or update if the primary key exists (`INSERT … ON CONFLICT DO UPDATE`). |
| **Narrow vs wide** | Narrow (map, filter): no data movement. Wide (reduceByKey, join, groupBy, sortBy): shuffle → new stage. |
| **DAG / lazy evaluation** | Transformations only build the plan; an action (collect, count, show, write) runs it. |

---

## 4. Likely discussion questions (with short answers)

**General / architecture**
1. *Why Kafka between every component?* Decoupling and buffering: producer, NiFi and Spark can run at
   different speeds, restart independently, and replay data from stored offsets.
2. *Why two Kafka hops (raw and clean)?* Required by the guidelines, and it keeps raw data for re-processing,
   while every consumer of `energy-clean` gets the same trusted data.
3. *What happens if Spark is down for an hour?* Messages wait in `energy-clean`; on restart Spark reads from
   the offsets in its checkpoint — nothing lost.
4. *What is your data volume?* 3 559 raw readings (6 days × 24 h × 24 devices + dirt). The design scales by
   adding partitions/brokers/executors.
5. *Why run everything in `local[*]`?* One laptop; `local[*]` uses all cores. On a cluster only `--master` changes.

**Kafka**
6. *Why `site_id` as key?* Same site → same partition → readings in order per site; spike logic per device
   relies on that order.
7. *Why are partitions uneven (2661/448/450)?* Only 8 keys; the hash put 6 of them on partition 0.
8. *What is an offset? Who stores NiFi's?* Position in a partition; Kafka stores it for group `nifi-etl`
   (`kafka-consumer-groups.sh --describe --group nifi-etl`).
9. *What does `acks="all"` do?* The producer waits until the broker has written the message (safest).
10. *What is KRaft and why `--standalone`?* Kafka's built-in metadata quorum; standalone = this single node is
    the only controller.
11. *Replication factor 1 — risk?* Losing the disk loses the data; acceptable on a laptop, use 3 in production.
12. *How do you see the lag?* `./scripts/check_nifi.sh` → `LAG` column (0 = caught up).

**NiFi**
13. *Why do ETL in NiFi instead of Spark?* Visual, configurable without code, back-pressure, provenance,
    retries/error routing; Spark gets clean data and focuses on analytics.
14. *What is a FlowFile? How many records in one?* Content + attributes; with RECORD strategy, all messages
    polled together (often hundreds).
15. *How are the 6 timestamp formats converted?* UpdateRecord with one property per format; the RecordPath
    filter `matchesRegex` picks the records, Expression Language `toDate/format` converts to UTC.
16. *Why convert to UTC?* One unambiguous instant; local hour is added separately (`hour_of_day`).
17. *How are device names normalised?* LookupRecord + SimpleKeyValueLookupService dictionary (`a/c`→`AC`).
18. *How do you detect invalid records?* QueryRecord SQL `CASE` returns the first broken rule → `invalid`
    relationship with `rejection_reason`.
19. *Why `CASE` and not `AND` for the checks?* SQL may evaluate all parts of an `AND`, so
    `CAST('' AS DOUBLE)` could crash; `CASE` stops at the first true condition.
20. *How does deduplication work?* DeduplicateRecord stores every `reading_id` in a MapCacheServer; a second
    occurrence goes to `duplicate`.
21. *What if the same data is replayed?* Everything is a duplicate → reset the cache (`nifi_flow.py reset`).
22. *How did you find the "Watts labelled kW" problem?* `3.000 kW` vs energy counter `0.0030 kWh` — 1000× off;
    processor 5 cross-checks and relabels.
23. *What does `${avro.schema}` do?* Each writer stores the record schema in that attribute; the next reader
    uses it, so new fields travel with the data.
24. *Show provenance.* Processor → View data provenance → event → Content (input/output) / Lineage.
25. *What is back-pressure here?* Each queue: 10 000 FlowFiles / 1 GB; when full the previous processor waits.
26. *What happens on a processing error?* `failure` → "Tag processing failures" → `energy-rejected`;
    Kafka publish failures loop back (retry).

**Spark Structured Streaming**
27. *How does Spark read Kafka?* `readStream.format("kafka")` with `subscribe`; value is binary →
    `cast("string")` → `from_json` with our schema.
28. *Why `--packages`?* Spark doesn't ship the Kafka connector or the PostgreSQL driver; Maven downloads them.
29. *What is a micro-batch / trigger?* Every 5 s Spark processes all new messages as one small batch.
30. *Tumbling vs sliding window here?* Peak/renewable: tumbling 1 h. Devices: sliding 3 h every 1 h.
31. *Why a 10-minute watermark?* Allows 10 min of lateness, then finalises windows and frees state.
32. *What did the watermark do to the raw file order?* Copies of 6 Nov readings near the top pushed the
    watermark to 6 Nov → ~90 % of the on-time data was dropped as late. Replaying in time order fixed it.
33. *Which output mode and why?* `update` for aggregations (see a window change live, upsert in DB);
    `append` for spikes (each reading processed once). `complete` would resend all windows every batch.
34. *Why `foreachBatch`?* To write to PostgreSQL (no streaming JDBC sink), to Kafka and the console from one
    query, and to use batch-only operations like `rank()`.
35. *How is the spike baseline computed?* Join each reading with the same device + same hour of day from the
    previous 7 days (history from PostgreSQL + the batch), median via `percentile_approx`.
36. *How good is detection?* All 26 injected spikes that cross the rule were found; 17 others are below the
    rule by design (standby loads, or still under 1.8× usual). Simulator: 0 false alarms.
37. *What is the checkpoint for? What if you delete it?* Offsets + window state. Deleted → the query starts
    again from `startingOffsets` (earliest) and recomputes everything; the upsert prevents duplicates in DB.
38. *How are voltage alerts done?* 230 V sites: outside 207–253 V (±10 %); factories 380 V: 342–418 V; 0 V = outage.

**Database**
39. *Why PostgreSQL and not NoSQL?* Data is structured with a fixed schema; we need joins, window
    functions, aggregations and views for the report; upserts with primary keys; ACID. Volume is small. A
    NoSQL store (Cassandra/Mongo) fits huge write rates or flexible documents, which we don't need.
40. *Why upsert instead of plain append?* In update mode the same window is emitted many times
    (each time it changes); append would store duplicates. Upsert keeps the latest value per key.
41. *Why a staging table?* Spark's JDBC writer only does insert/overwrite; the merge (`ON CONFLICT`) is SQL,
    run by psycopg2 after the batch is staged.
42. *Why `DISTINCT ON` in the upsert?* If one batch contains the same key twice, `ON CONFLICT DO UPDATE`
    would fail ("cannot affect row a second time").
43. *Why TIMESTAMPTZ and `timezone = Africa/Cairo`?* Store exact instants, display local time.

**Batch / Spark Core**
44. *Narrow vs wide in `rdd_analysis.py`?* `filter`, `map` narrow; `reduceByKey`, `distinct`, `sortBy` wide
    (shuffle → new stage; see `+-` in `toDebugString`).
45. *Why `cache()` the rows RDD?* It's used by three analyses; without cache the file is re-read each time.
46. *`reduceByKey` vs `groupByKey`?* `reduceByKey` combines locally before the shuffle (less data moved).
47. *Results?* Overall peak 17:00 (factories/offices); homes peak 19:00; motors 28.6 % and compressors 20.3 %
    of energy; AC = 77–85 % of home use; solar homes produce more than they use.

---

## 5. Team roles (6–7 people)

Each member presents their part and must also answer section-4 questions about it.

| # | Role | Files to master | Demo moment |
|---|---|---|---|
| 1 | **Data source** | `producer/kafka_producer.py`, `data/energy_consumption_raw.csv`, `scripts/run_producer.sh` | Explain the dirt in the CSV, start the producer, show `Sent [...]` lines and `injected_spikes.csv` |
| 2 | **Kafka** | `scripts/create_topics.sh`, `scripts/start_all.sh` (Kafka part), `scripts/check_nifi.sh` | Topics/partitions, keys, offsets, consumer group lag, console consumer on `energy-alerts` |
| 3 | **NiFi ETL** | `nifi/README_NIFI.md`, `nifi/energy_etl_flow.json`, `nifi/sql/*`, `nifi/schemas/*`, `nifi/nifi_flow.py` | Canvas walk-through, processors 2/6/9 config, provenance lineage |
| 4 | **Spark analytics A** | `streaming/common.py`, `peak_hours` + `renewable_vs_grid` in `energy_analytics.py`, `scripts/run_spark.sh` | readStream/from_json, windows, watermark, output modes, checkpoints |
| 5 | **Spark analytics B** | `device_breakdown` + `spike_detection` in `energy_analytics.py` | Sliding windows, foreachBatch, baseline join, alerts to Kafka; detected vs injected |
| 6 | **Database** | `db/schema.sql`, `db/queries.sql`, `upsert()` in `common.py` | Tables/keys/views, upsert, run `queries.sql`, why relational |
| 7 | **Integration & report** | `batch/*`, `scripts/demo.sh`, `scripts/reset_pipeline.sh`, `README.md` | RDD narrow/wide + DAG, Spark SQL, charts, end-to-end run order, troubleshooting |

With 6 people, roles 4 and 5 merge or role 7 is shared.

---

## 6. Small experiments to understand it (try them!)

* `./scripts/run_producer.sh --order file` after a reset → watch most windows disappear (watermark).
* Stop Spark (Ctrl+C) half-way, start it again → it continues from the checkpoint, no duplicates in DB.
* In NiFi, stop processor 10 → the queue before it grows; once 10 000 FlowFiles queue up, processor 9 stops
  (back-pressure). Start it again.
* Change `SPIKE_FACTOR` to 1.5 → more alerts; to 3.0 → fewer. Reset and re-run to compare.
* `--source sim --speed 600` → a fresh, cleaner dataset with known spikes.
