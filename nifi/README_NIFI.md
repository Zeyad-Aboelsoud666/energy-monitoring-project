# NiFi ETL flow — steps 2 and 3 of the pipeline

```
Kafka energy-raw ──► [NiFi "Energy ETL"] ──► Kafka energy-clean     (valid, transformed)
                                        └──► Kafka energy-rejected  (invalid / duplicate + rejection_reason)
```

NiFi 2.13.0 · UI: **https://localhost:8443/nifi** · login **admin / energyNifi2026**
(set by `scripts/start_all.sh` with `nifi.sh set-single-user-credentials`; the browser warns about the
self-signed certificate the first time → *Advanced → Proceed*).

| File | What it is |
|---|---|
| `energy_etl_flow.json` | The whole flow as a NiFi **flow definition** (processors, connections, controller services). Import this. |
| `nifi_flow.py` | Helper that talks to NiFi's REST API: `deploy`, `start`, `stop`, `status`, `reset`. (`build` is how the JSON was generated.) |
| `schemas/raw_reading.avsc` | Avro schema of a raw message: 17 fields, all strings. |
| `schemas/clean_reading.avsc` | Avro schema of a clean message = the contract with Spark. |
| `sql/rejection_reason.sql` | The validation rules (used by processor 6). |
| `sql/fix_units.sql` | Unit cross-check (processor 5). |
| `sql/transform.sql` | Transform & enrich (processor 9). |

---

## 1. Import the flow (2 ways)

**Automatic** (what we use in the demo):

```bash
.venv/bin/python nifi/nifi_flow.py deploy
```

It uploads `energy_etl_flow.json` as process group **Energy ETL**, enables its 8 controller services and
starts all processors. `python nifi/nifi_flow.py status` prints the in/out counters of each processor.

**By hand in the UI**:

1. Drag the **Process Group** icon (top toolbar) onto the canvas.
2. Click the **upload** icon at the right of the *Name* field and choose `nifi/energy_etl_flow.json` → *Add*.
3. Right-click the group → **Controller Services** → enable all 8 (lightning icon) → back.
4. Right-click the group → **Start**.

---

## 2. What the flow looks like

```
 1 ConsumeKafka energy-raw ──(parse failure)──► Dead letter (funnel)
   │ success
 2 UpdateRecord - normalize timestamps
   │
 3 UpdateRecord - standardize text
   │
 4 LookupRecord - canonical device name
   │
 5 QueryRecord - fix unit labels
   │ fixed
 6 QueryRecord - validate ──(invalid)─────────────────────────► PublishKafka energy-rejected
   │ valid                                                         ▲          ▲
 7 DeduplicateRecord - reading_id ──(duplicate)──► Tag duplicates ─┘          │
   │ non-duplicate                                                            │
 8 UpdateRecord - local time fields          (failure of 2-9) ──► Tag processing failures
   │
 9 QueryRecord - transform & enrich
   │ clean
10 PublishKafka energy-clean
```

---

## 3. Controller services (shared configuration used by the processors)

A **controller service** is configured once and shared by many processors — e.g. one Kafka connection
instead of typing `localhost:9092` in every processor.

| Name | Type | Key settings | Used by |
|---|---|---|---|
| Kafka Connection | `Kafka3ConnectionService` | Bootstrap Servers `localhost:9092`, Security Protocol `PLAINTEXT` | 1, 10, PublishKafka energy-rejected |
| Raw JSON Reader | `JsonTreeReader` | Schema Access Strategy *Use 'Schema Text' Property*; Schema Text = contents of `schemas/raw_reading.avsc` | 1 |
| JSON Reader (schema from attribute) | `JsonTreeReader` | Schema Access Strategy *Use 'Schema Text' Property*; Schema Text `${avro.schema}` | 2–10 |
| JSON Writer | `JsonRecordSetWriter` | Schema Write Strategy *Set 'avro.schema' Attribute*; Schema Access *Inherit Record Schema*; Output Grouping *One Line Per Object* | 1–8, 10 |
| Clean JSON Writer | `JsonRecordSetWriter` | like JSON Writer, but Schema Access *Use 'Schema Text' Property* = `schemas/clean_reading.avsc` → forces numbers to double/int | 9 |
| Device Name Dictionary | `SimpleKeyValueLookupService` | one property per variant: `ac`→`AC`, `a/c`→`AC`, `air conditioner`→`AC`, `fridge`→`Refrigerator`, `refrigrator`→`Refrigerator`, `lift`→`Elevator`, … (35 entries) | 4 |
| Dedup Cache Server | `MapCacheServer` | Port 4557, Max entries 200000, FIFO eviction | (server for the client below) |
| Dedup Cache Client | `MapCacheClientService` | Server Hostname `localhost`, Port 4557 | 7 |

**Why `${avro.schema}`?** Every writer puts the schema of the records it wrote into the FlowFile attribute
`avro.schema`; the next processor's reader reads it from there. So when processor 2 adds the field
`etl_processed_at`, every later processor knows about it without us editing a schema.

---

## 4. The processors, one by one (manual build guide)

For every record processor: Record Reader = **JSON Reader (schema from attribute)**, Record Writer =
**JSON Writer** unless written otherwise. Connect each one to the next with the relationship given.

### 1 · ConsumeKafka energy-raw — *extract*
| Property | Value |
|---|---|
| Kafka Connection Service | Kafka Connection |
| Group ID | `nifi-etl` |
| Topics | `energy-raw` |
| auto.offset.reset | `earliest` |
| Processing Strategy | `RECORD` |
| Record Reader / Writer | Raw JSON Reader / JSON Writer |
| Run Schedule (Scheduling tab) | 1 sec |

Reads messages as consumer group `nifi-etl`. With the RECORD strategy many Kafka messages become one
FlowFile containing many records (efficient). `success` → 2, `parse failure` → *Dead letter* funnel.

### 2 · UpdateRecord - normalize timestamps — *transform*
Replacement Value Strategy: **Literal Value**. Each dynamic property is a RecordPath **with a filter**, so it
only touches the records whose timestamp has that format; the value is an Expression Language formula
(`field.value` = the current value):

| Property (RecordPath) | Value (Expression Language) | Example input |
|---|---|---|
| `/timestamp[matchesRegex(., '[0-9]{10}')]` | `${field.value:toNumber():multiply(1000):format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | `1793484000` (epoch s) |
| `/timestamp[matchesRegex(., '[0-9]{13}')]` | `${field.value:toNumber():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | `1793484000000` (epoch ms) |
| `/timestamp[matchesRegex(., '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([+-][0-9]{2}:[0-9]{2}\|Z)')]` | `${field.value:toDate("yyyy-MM-dd'T'HH:mm:ssXXX"):format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | `2026-11-01T20:00:00+02:00` |
| `/timestamp[matchesRegex(., '[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}')]` | `${field.value:trim():toDate("yyyy-MM-dd HH:mm:ss", "Africa/Cairo"):format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | `2026-11-01 00:00:00` |
| `/timestamp[matchesRegex(., '[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}')]` | same with `"yyyy/MM/dd HH:mm"` | `2026/11/01 00:00` |
| `/timestamp[matchesRegex(., '[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}')]` | same with `"dd/MM/yyyy HH:mm"` | `01/11/2026 00:00` |
| `/timestamp[matchesRegex(., '[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2} [AP]M')]` | same with `"MM/dd/yyyy hh:mm a"` | `11/01/2026 01:00 AM` |
| `/etl_processed_at` | `${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | (new field) |

Times without a zone are meter-local **Cairo time (UTC+2)**; everything leaves as ISO-8601 **UTC**
(`2026-10-31T22:00:00Z`). Empty timestamps match nothing and are rejected in step 6.

### 3 · UpdateRecord - standardize text — *transform*
Replacement Value Strategy: **Record Path Value** (the value is a RecordPath function):

| Property | Value |
|---|---|
| `/site_id` | `toUpperCase(trim(/site_id))` — `site-005` → `SITE-005` |
| `/site_type` | `toLowerCase(trim(/site_type))` |
| `/city` | `toLowerCase(replaceRegex(/city, '\s', ''))` — `Port Said`/`PortSaid` → `portsaid` |
| `/power_value`, `/energy_value`, `/voltage_v`, `/solar_output_kwh`, `/outdoor_temp_c` | `trim(/<same field>)` — `" 222.7 "` → `"222.7"` |
| `/power_unit`, `/energy_unit` | `toLowerCase(trim(/<same field>))` — `W`/`watt`/`kW` → `w`/`watt`/`kw` |
| `/status` | `toUpperCase(trim(/status))` |

### 4 · LookupRecord - canonical device name — *transform / enrich*
| Property | Value |
|---|---|
| Lookup Service | Device Name Dictionary |
| Routing Strategy | Route to 'success' |
| Result RecordPath | `/device_canonical` |
| `key` (dynamic property) | `toLowerCase(trim(/device_name))` |

`A/C` → key `a/c` → dictionary → `AC`. An unknown name leaves `device_canonical` empty → rejected in 6 as
`unknown_device`.

### 5 · QueryRecord - fix unit labels — *transform*
Dynamic property **`fixed`** = `sql/fix_units.sql`. Include Zero Record FlowFiles `false`; auto-terminate
`original`. Some meters label Watts as kW (`3.000 kW` for a water heater on standby, while its energy
counter says `0.0030 kWh` in that hour). If `value/1000` matches the energy counter (±50 %) the unit is
changed to `w`. This rescued ~50 readings in our dataset.

### 6 · QueryRecord - validate — *validate*
Two dynamic properties = two output relationships (each is a SQL query on the table `FLOWFILE`):

* **`valid`** = `SELECT * FROM FLOWFILE WHERE (<rules>) IS NULL`
* **`invalid`** = `SELECT *, TRIM(<rules>) AS rejection_reason FROM FLOWFILE WHERE (<rules>) IS NOT NULL`

`<rules>` is `sql/rejection_reason.sql`: a `CASE` that returns the **first** broken rule or NULL:
`missing_reading_id`, `missing_timestamp`, `bad_timestamp_format`, `unknown_site` (not SITE-001…008),
`unknown_device`, `missing_power` (empty, `N/A`, `NaN`, `null`, `-`), `negative_power`,
`unknown_power_unit`, `power_out_of_range` (> 10 kW home device, > 40 kW building, > 60 kW factory —
catches the `99999` sentinel). `valid` → 7, `invalid` → PublishKafka energy-rejected.

### 7 · DeduplicateRecord - reading_id — *deduplicate*
| Property | Value |
|---|---|
| Deduplication Strategy | Multiple Files (`multiple`) |
| Distributed Map Cache Client | Dedup Cache Client |
| Cache Entry Identifier | `true` (store each new id in the cache) |
| Record Hashing Algorithm | `none` (store the id itself) |
| `reading_id` (dynamic property) | `/reading_id` |

First time an id is seen → `non-duplicate` → 8; seen before (in this or any earlier FlowFile) →
`duplicate` → *Tag duplicates* (UpdateRecord, Literal Value, `/rejection_reason` = `duplicate_reading_id`)
→ energy-rejected. The cache lives in memory: `nifi_flow.py reset` clears it.

### 8 · UpdateRecord - local time fields — *enrich*
Record Path Value strategy:

| Property | Value |
|---|---|
| `/hour_of_day` | `format(toDate(/timestamp, "yyyy-MM-dd'T'HH:mm:ss'Z'", 'GMT'), 'H', 'Africa/Cairo')` |
| `/day_of_week` | `format(toDate(/timestamp, "yyyy-MM-dd'T'HH:mm:ss'Z'", 'GMT'), 'EEEE', 'Africa/Cairo')` |

Peak hours are a *local-time* idea (people come home at 18:00 Cairo time, not UTC).

### 9 · QueryRecord - transform & enrich — *transform / enrich*
Record Writer = **Clean JSON Writer**. Dynamic property **`clean`** = `sql/transform.sql`:
* W → kW (`/1000`), Wh → kWh, round (kW 4 decimals, V 1 decimal, solar 3)
* `energy_kwh`: the meter's counter if it agrees with power × 1 h, otherwise power × 1 h
* voltage > 1000 V lost its decimal point (`2246.6` → `224.66`)
* canonical `site_type` (Home/Building/Factory), `city`, `status` (OK/WARN/FAULT), `device_name`
* `voltage_status`: `normal` / `sag` / `surge` / `outage` (0 V) / `unknown` — 207–253 V for 230 V sites,
  342–418 V for 380 V factories
* `net_grid_kw = power_kw − solar_kwh / 3` (each site has 3 metered devices sharing the solar)
* `is_peak_hour = hour_of_day BETWEEN 18 AND 21` (18:00–22:00)

### 10 · PublishKafka energy-clean — *load*
Kafka Connection Service = Kafka Connection, Topic Name `energy-clean`, Record Reader/Writer as above,
**Message Key Field `site_id`**, Transactions Enabled `false` (single broker, keeps it simple).
`failure` loops back to itself = automatic retry. *PublishKafka energy-rejected* is identical with topic
`energy-rejected`.

**Failures**: the `failure` relationship of processors 2–9 goes to *Tag processing failures*
(`/rejection_reason` = `processing_failure`) → energy-rejected; if even that fails, FlowFiles wait in the
*Dead letter* funnel queue where you can open them (right-click queue → *List queue*).

---

## 5. Why the ETL is in NiFi and not in Spark

* **Visual dataflow** — every rule is a box you can click; non-programmers can follow and change it.
* **Back-pressure** — each connection holds max 10 000 FlowFiles / 1 GB; if Kafka publishing slows down,
  NiFi stops pulling from energy-raw instead of running out of memory.
* **Data provenance** — NiFi records what happened to every FlowFile (content before/after each step).
* **Retry and error routing** — failures are routed (to energy-rejected), not lost and not crashing the job.
* **Separation of concerns** — Spark receives only clean, typed data and can focus on analytics.

## 6. Data Provenance (show this in the demo)

1. Right-click **6 QueryRecord - validate** → **View data provenance**.
2. Pick a `ROUTE`/`CONTENT_MODIFIED` event → **(i)** icon → tab **Content** → *View* input and output: the
   invalid records got a `rejection_reason`.
3. Click **Lineage** (the graph icon at the right of the row) to see the FlowFile's journey:
   RECEIVE (from Kafka) → … → SEND (to Kafka energy-clean / energy-rejected).
4. Global: top-right menu ☰ → **Data Provenance**, search by component name.

## 7. Screenshots for the report

1. The whole canvas inside **Energy ETL** (counters on every processor after a run).
2. Controller Services list (all 8 *Enabled*).
3. Configuration tabs of processors 2, 6 and 9 (shows the rules).
4. Provenance lineage of one FlowFile + content *before/after* of processor 9.
5. Output of `./scripts/check_nifi.sh` (clean vs rejected messages, rejection reasons, lag 0).
