# Real-time Energy Consumption Monitoring

Big Data course project — **Kafka → NiFi → Kafka → Spark Structured Streaming → PostgreSQL**.
Runs on **macOS** (Apple Silicon or Intel) and on **Windows through WSL2 (Ubuntu)**; the same scripts work
on both (and on plain Ubuntu Linux).

We stream smart-meter readings from 8 sites (4 homes, 2 office buildings, 2 factories in Egypt), clean them in
NiFi, and analyse them in real time with Spark:

1. **Peak hours** – when is electricity use highest?
2. **Device breakdown** – which devices (AC, motors, fridge, …) use the energy?
3. **Spikes** – sudden increases compared with what a device normally uses at that hour (+ voltage problems).
4. **Renewable vs grid** – how much of the consumption the solar panels cover.

Everything follows the six mandatory steps of the guidelines:

| Step | Guideline | Where |
|---|---|---|
| 1 | Publish the data source into Kafka | `producer/kafka_producer.py` → topic `energy-raw` |
| 2 | NiFi consumes from Kafka and performs ETL | `nifi/energy_etl_flow.json` (processors 1–9) |
| 3 | Load the transformed data back into Kafka | NiFi → `energy-clean` (+ `energy-rejected`) |
| 4 | Spark consumes from Kafka in real time | `streaming/common.py` → `readStream.format("kafka")` |
| 5 | Analytics with Spark Streaming | `streaming/energy_analytics.py` (4 queries) |
| 6 | Store the results in a database | PostgreSQL `energy_db` (`db/schema.sql`) |

## Architecture

```mermaid
flowchart LR
    CSV[(energy_consumption_raw.csv<br/>or simulator)] --> P[1 Python producer<br/>kafka-python]
    P -->|key = site_id| RAW[[Kafka<br/>energy-raw<br/>3 partitions]]
    RAW --> N[2 NiFi ETL<br/>validate · clean · convert<br/>deduplicate · enrich]
    N -->|valid| CLEAN[[Kafka<br/>energy-clean<br/>3 partitions]]
    N -->|invalid + reason| REJ[[Kafka<br/>energy-rejected]]
    CLEAN --> S[4-5 Spark Structured Streaming<br/>peak hours · device breakdown<br/>spike detection · solar vs grid]
    S -->|foreachBatch + JDBC upsert| PG[(6 PostgreSQL<br/>energy_db<br/>5 tables + 5 views)]
    S -->|to_json struct| ALERTS[[Kafka<br/>energy-alerts]]
    PG --> B[Batch: RDD + Spark SQL<br/>+ matplotlib charts]
```

## Project layout

```
producer/kafka_producer.py      step 1  CSV replay / simulator -> energy-raw
nifi/energy_etl_flow.json       steps 2-3  NiFi flow definition (import this)
nifi/nifi_flow.py               deploy / start / stop / status / reset the flow via REST
nifi/README_NIFI.md             processor-by-processor manual build guide + provenance
nifi/sql/*.sql, nifi/schemas/   the validation / transform SQL and the Avro schemas
streaming/common.py             step 4  SparkSession, schema, readStream, upsert helper
streaming/energy_analytics.py   steps 5-6  the 4 streaming queries
db/schema.sql                   step 6  tables, indexes, views
db/queries.sql                  the analysis queries for the demo
batch/rdd_analysis.py           Spark Core: map / reduceByKey, narrow vs wide
batch/dataframe_sql_analysis.py DataFrame API + temp view + Spark SQL
batch/report_charts.py          PNG charts from PostgreSQL -> output/charts/
scripts/                        env, check_setup, start/stop, topics, producer, spark, checks, demo, reset
data/energy_consumption_raw.csv the dataset we were given (dirty, 3 559 rows)
data/clean_history.csv          clean readings exported from PostgreSQL (batch input)
docs/STUDY_GUIDE.md             explanations, concepts, 40+ questions, team roles
```

---

## 1. Setup on a new computer (once)

Versions (= course versions, all verified):

| Tool | Version | Where it ends up |
|---|---|---|
| Java | **JDK 21** (one JDK for NiFi, Kafka and Spark) | Homebrew / apt |
| Kafka | **4.3.2** (Scala 2.13), KRaft mode | `~/kafka` |
| NiFi | **2.13.0** | `~/nifi` |
| Spark / PySpark | **4.2.1** (pip, inside `.venv`) | `.venv` |
| kafka-python | **2.2.15** | `.venv` |
| Python | **3.12** | Homebrew / apt |
| PostgreSQL | **16** | Homebrew / apt service |
| JDBC driver | `org.postgresql:postgresql:42.7.15` | downloaded by Spark `--packages` |

**Java 21 for everything**: NiFi 2.13 requires Java 21; Spark 4.2 supports 17/21; Kafka 4.3 brokers need 17+.
`scripts/env.sh` finds JDK 21 by itself (even if other Java versions are installed), so you don't have to set
`JAVA_HOME`. You need about **8 GB RAM** and **4 GB disk** (NiFi alone is ~1.9 GB unpacked) and internet for
the first run (Spark downloads its Kafka/JDBC jars once).

Pick **1A** (Mac) or **1B** (Windows), then do **1C** (same on both).

### 1A. macOS (any Mac, Apple Silicon or Intel)

Run in **Terminal** (macOS uses zsh by default):

```bash
# Homebrew, if you don't have it (https://brew.sh)
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Java 21, Python 3.12, PostgreSQL 16 (no sudo needed)
brew install openjdk@21 python@3.12 postgresql@16 git
brew services start postgresql@16
```

Homebrew's Postgres already has a superuser named after your Mac account with no password, so there is nothing
else to configure for the database.

### 1B. Windows 10/11 (WSL2 + Ubuntu 24.04)

The pipeline runs inside Ubuntu on WSL2; you use the **Windows browser** for the NiFi UI.

**1. Install WSL** — open **PowerShell as Administrator**:

```powershell
wsl --install -d Ubuntu-24.04
```

Restart when asked, open **Ubuntu** from the Start menu, and create your Linux user name + password.
Everything below runs in that **Ubuntu terminal**, not in PowerShell.

**2. Install the tools** (Ubuntu 24.04 ships exactly Python 3.12, PostgreSQL 16 and OpenJDK 21):

```bash
sudo apt update
sudo apt install -y openjdk-21-jdk python3.12 python3.12-venv postgresql zsh git curl unzip netcat-openbsd
```

**3. Create your database user** (the scripts connect as your Linux user with password `energy2026`, set in
`scripts/env.sh` as `PGPASSWORD`):

```bash
sudo service postgresql start
sudo -u postgres psql -c "CREATE ROLE $USER LOGIN SUPERUSER PASSWORD 'energy2026';"
```

**Notes for WSL**
- Keep the project in your Linux home (`~/energy-monitoring-project`), **not** under `/mnt/c/...`: the Windows
  drive is slow for Kafka/Spark and breaks the scripts' executable bits.
- `start_all.sh` / `stop_all.sh` run `sudo service postgresql start|stop`, so they ask for your Linux
  password once.
- WSL gives Linux half your RAM by default. With 8 GB total, give it more: create
  `C:\Users\<you>\.wslconfig` with `[wsl2]` and `memory=6GB` on the next line, then `wsl --shutdown` in PowerShell.
- `localhost` in the Windows browser reaches WSL, so the NiFi UI is https://localhost:8443/nifi.

### 1C. Kafka, NiFi, project and Python packages (Mac and Windows/WSL)

From your home folder, in Terminal (Mac) or the Ubuntu terminal (Windows):

```bash
cd ~

# Kafka 4.3.2 -> ~/kafka   (~130 MB)
curl -fLO https://archive.apache.org/dist/kafka/4.3.2/kafka_2.13-4.3.2.tgz
tar -xzf kafka_2.13-4.3.2.tgz && mv kafka_2.13-4.3.2 ~/kafka && rm kafka_2.13-4.3.2.tgz

# NiFi 2.13.0 -> ~/nifi   (~890 MB download, takes a while)
curl -fLO https://archive.apache.org/dist/nifi/2.13.0/nifi-2.13.0-bin.zip
unzip -q nifi-2.13.0-bin.zip && mv nifi-2.13.0 ~/nifi && rm nifi-2.13.0-bin.zip

# The project (private repo: GitHub asks you to sign in; teammates must be added as collaborators)
git clone https://github.com/Zeyad-Aboelsoud666/energy-monitoring-project.git
cd energy-monitoring-project

# Python 3.12 environment with PySpark 4.2.1 + kafka-python 2.2.15
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
chmod +x scripts/*.sh
```

No git access? On GitHub use **Code → Download ZIP**, unzip it into your home folder, then run the last three
commands inside it.

### 1D. Test the setup

```bash
./scripts/check_setup.sh
```

Every line must say `OK` (the PostgreSQL login line appears once the server is running):

```
  OK       Java 21        (/opt/homebrew/opt/openjdk@21/...   or /usr/lib/jvm/java-21-openjdk-amd64)
  OK       Python 3.12    (.venv)
  OK       PySpark 4.2.1, kafka-python 2.2.15
  OK       Kafka 4.3.2    (~/kafka)
  OK       NiFi 2.13.0    (~/nifi)
  OK       psql 16.x
  OK       PostgreSQL login as <you>
  OK       nc / curl / unzip
All good. Next: ./scripts/start_all.sh
```

A `MISSING` line prints the command that fixes it.

### What the scripts do for you

- `start_all.sh` formats Kafka's KRaft storage on the first run (the course commands, with `bin/*.sh` instead
  of `bin\windows\*.bat`):
  ```bash
  cd ~/kafka
  KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
  bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
  bin/kafka-server-start.sh config/server.properties
  ```
- It creates the `energy_db` database and its tables (`db/schema.sql`).
- It sets the **NiFi login**: https://localhost:8443/nifi, user **`admin`**, password **`energyNifi2026`**
  (`bin/nifi.sh set-single-user-credentials admin energyNifi2026`; change both in `scripts/env.sh` if you
  want). Accept the self-signed certificate warning in the browser.

> Keep the project in a folder **without spaces** in its path if you can (e.g. `~/energy-monitoring-project`).
> `env.sh` works around a PySpark launcher bug with spaces, but other tools may not.

---

## 2. Run order (the demo)

`./scripts/demo.sh` prints this run-book. Four terminals, all in the project folder (`cd ~/energy-monitoring-project`).
On Windows these are four **Ubuntu** tabs in Windows Terminal (the `v` button → Ubuntu), and you open the NiFi UI in
your normal Windows browser.

| # | Terminal | Command | What you should see |
|---|---|---|---|
| 1 | T1 | `./scripts/start_all.sh` | `PostgreSQL ready`, `Kafka broker up on localhost:9092`, `NiFi UI: https://localhost:8443/nifi` |
| 2 | T1 | `./scripts/create_topics.sh` | 4 topics: raw (3), clean (3), rejected (1), alerts (1) partitions |
| 3 | T1 | `.venv/bin/python nifi/nifi_flow.py deploy` | `Deployed and started 'Energy ETL'` — 13 processors running on the canvas |
| 4 | T1 | `./scripts/reset_pipeline.sh` *(optional, for a clean start)* | empties topics, checkpoints, tables and the dedup cache |
| 5 | T2 | `./scripts/run_spark.sh` | first time: Maven downloads; then `started query 'peak'` … `'renewable'` |
| 6 | T3 | `~/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic energy-alerts --formatter-property print.key=true` | alert JSON lines appear while data flows |
| 7 | T4 | `./scripts/run_producer.sh` | `Sent [SITE-001] {...}` for each reading; ends with `Done: 3559 readings sent ... 59 spikes injected` (~2.7 min) |
| 8 | T4 | `./scripts/check_nifi.sh` | clean ≈ 3 204, rejected 355 with reasons, consumer-group lag 0 |
| 9 | T4 | `psql -d energy_db -f db/queries.sql` | peak hours, device ranking, spikes per day, renewable share |
| 10 | T4 | `./scripts/run_batch.sh` (export + RDD + DataFrame/SQL + charts; it loads `env.sh` so `spark-submit` finds Spark) | batch results + 4 PNGs in `output/charts/` |
| 11 | all | Ctrl+C in T2/T3, then `./scripts/stop_all.sh` | everything stopped |

`source scripts/env.sh` in a terminal gives you `psql`, `JAVA_HOME`, `$KAFKA_HOME` etc. on the PATH.

### Expected output at each stage (from our verification run, 28 Nov 2026)

**Producer** (`energy-raw`): 3 559 raw messages, partitions 0/1/2 = 2 661 / 448 / 450 (key = site_id; 8
keys hashed into 3 partitions, so the split is uneven — that is how keyed partitioning works).

**NiFi** (`energy-clean` / `energy-rejected`): **3 204 clean + 355 rejected = 3 559**. Rejected:
`missing_power` 195, `duplicate_reading_id` 93, `missing_timestamp` 32, `power_out_of_range` 32,
`negative_power` 3. A clean message:

```json
{"reading_id":"R000007","event_time":"2026-10-31T22:00:00Z","site_id":"SITE-003","site_type":"Home",
 "city":"Alexandria","meter_id":"MTR003","device_id":"DEV-003-1","device_name":"Water Heater",
 "power_kw":0.003,"energy_kwh":0.003,"voltage_v":222.0,"voltage_status":"normal","solar_kwh":0.0,
 "net_grid_kw":0.003,"outdoor_temp_c":17.5,"status":"OK","notes":null,"hour_of_day":0,
 "day_of_week":"Sunday","is_peak_hour":false,"etl_processed_at":"2026-11-28T16:38:43Z"}
```
(raw: `"device_name":"Boiler","power_value":"3.0","power_unit":"watt","site_type":"home"`)

**Spark console** (every 5 s): `[peak]` updated hourly windows + the peak hour per site, `[devices]` kWh and
% share per device in 3-hour sliding windows, `[spikes] batch N: K ALERTS` table, `[renewable]` hours with
solar.

**PostgreSQL**: `readings_clean` 3 204 · `hourly_consumption` 1 152 (= 144 h × 8 sites) ·
`device_consumption` 3 497 · `spike_alerts` 111 (93 power spikes + 18 voltage outages) ·
`renewable_summary` 1 152 · all 5 views return rows. `energy-alerts` topic: 111 messages.

**Results in one paragraph:** overall load peaks at **17:00** (factories and offices dominate), but
**homes peak at 19:00**, inside the 18–22 evening window. Industrial motors (28.6 %) and compressors
(20.3 %) use the most energy; in homes the AC is 77–85 % of the bill. Homes with solar (SITE-001/003)
produce more than they use over the day; SITE-005 covers 66 % of its consumption with solar.

**Spike detection vs injected spikes.** The producer multiplies 2 % of readings by 2–3× and logs them in
`output/injected_spikes.csv`. CSV run: 59 injected → 5 rejected by NiFi (landed on rows with other errors),
11 on day 1 (no baseline yet) → **43 checkable, 26 detected**. All 17 misses are below the rule by design:
a standby load (TV 3 W × 3 = 9 W is not a meaningful spike: `MIN_SPIKE_DELTA_KW = 0.1`), or the
multiplied value is still under 1.8 × the usual value for that hour. **Every injected spike that crosses
the rule (26/26) was detected.** The 67 other power-spike alerts are anomalies already in the dataset
(e.g. central AC running at night). Simulator run (`--source sim`): 64 checkable, 38 detected, 26 missed
were all standby loads, **0 false alarms**.

---

## 3. Troubleshooting

| Problem | Fix |
|---|---|
| **`JAVA_HOME` not set / wrong Java** (`UnsupportedClassVersionError`, NiFi refuses to start) | `source scripts/env.sh` picks JDK 21 even when other versions are installed; `./scripts/check_setup.sh` shows which one. Not found → Mac: `brew install openjdk@21`; WSL/Ubuntu: `sudo apt install openjdk-21-jdk`. Check with `java -version` → 21. |
| **`Could not find valid SPARK_HOME`** / **`/bin/spark-class: No such file or directory`** | `spark-submit` was run without `env.sh`, so it used the system `python3` (no PySpark). Use `./scripts/run_spark.sh` / `./scripts/run_batch.sh`, or run `source scripts/env.sh` first in that terminal. |
| **Port 9092 already in use** | Another Kafka is running: `lsof -nP -iTCP:9092 -sTCP:LISTEN`, then `~/kafka/bin/kafka-server-stop.sh` or `kill <PID>`. |
| **Port 8443 already in use** | Old NiFi: `~/nifi/bin/nifi.sh stop`; or change `nifi.web.https.port` in `~/nifi/conf/nifi.properties`. |
| **`Failed to find data source: kafka`** | The Kafka connector jar is missing: start Spark with `./scripts/run_spark.sh` (it passes `--packages`), or keep `.config("spark.jars.packages", …)` in `common.py`. First run needs internet. |
| **Scala / Spark version mismatch** (`NoSuchMethodError`, `ClassNotFoundException: scala...`) | Package suffix must match Spark's Scala: Spark 4.2.1 → `_2.13` and version `4.2.1` exactly: `spark-sql-kafka-0-10_2.13:4.2.1`. Don't mix with `_2.12` or `3.x` jars; delete `~/.ivy2.5.2` if a wrong one was cached. |
| **NiFi login fails** | `~/nifi/bin/nifi.sh set-single-user-credentials admin energyNifi2026` then `~/nifi/bin/nifi.sh restart`. Without it, the generated login is in `~/nifi/logs/nifi-app.log` (search `Generated Username`). Password needs ≥ 12 characters. Use `https://`, not `http://`. |
| **NiFi processors stay invalid** | Controller services are disabled: group → Controller Services → enable all (or `python nifi/nifi_flow.py start`). |
| **JDBC driver not found** (`No suitable driver`, `ClassNotFoundException: org.postgresql.Driver`) | `org.postgresql:postgresql:42.7.15` must be in `--packages` (it is in `SPARK_PACKAGES` in `env.sh`), and `driver` must be `org.postgresql.Driver` in `JDBC_PROPS`. |
| **`psql: command not found`** | Mac: `postgresql@16` is keg-only, so `source scripts/env.sh` (adds it to PATH). WSL/Ubuntu: `sudo apt install postgresql`. |
| **`password authentication failed for user ...`** / **`role ... does not exist`** (WSL/Ubuntu) | Create the role from section 1B: `sudo -u postgres psql -c "CREATE ROLE $USER LOGIN SUPERUSER PASSWORD 'energy2026';"`. Already exists with another password: `sudo -u postgres psql -c "ALTER ROLE $USER PASSWORD 'energy2026';"`. |
| **`zsh: no such file or directory` / `\r: command not found` / `bad interpreter`** (Windows) | zsh missing → `sudo apt install zsh`. `\r` errors mean Windows line endings: clone inside Ubuntu (not with Git for Windows), or run `git config --global core.autocrlf false` and clone again. |
| **`Permission denied` running `./scripts/...`** | `chmod +x scripts/*.sh` (happens after Download ZIP, or when the project is under `/mnt/c`). |
| **NiFi UI does not open from the Windows browser** | Check NiFi is up inside Ubuntu: `curl -sk https://localhost:8443/nifi/ -o /dev/null && echo up`. If it is up, run `wsl --shutdown` in PowerShell, reopen Ubuntu and `./scripts/start_all.sh` again (restores localhost forwarding). |
| **Spark shows no new windows / data "disappears"** | Data older than the watermark is dropped. If you replay with `--order file`, the early "future" rows push the watermark ahead. Use the default `--order time`, then reset (below). |
| **Re-run from zero: reset checkpoints and consumer offsets** | `./scripts/reset_pipeline.sh` (stops NiFi flow, clears its queues + dedup cache, deletes/recreates topics = offsets gone, deletes `checkpoints/`, truncates tables). By hand: `rm -rf checkpoints/` and `~/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group nifi-etl --reset-offsets --to-earliest --all-topics --execute` (NiFi must be stopped). |
| **Everything is rejected as `duplicate_reading_id`** | You replayed the same data while NiFi still remembers the ids: `./scripts/reset_pipeline.sh` (or `python nifi/nifi_flow.py reset` then `start`). |
| **`find-spark-home: ... No such file or directory`** | Path with spaces; `env.sh` sets `SPARK_HOME` to avoid it — always start Spark via `scripts/run_spark.sh`. |
| **Spark: `Your hostname ... resolves to a loopback address`** | Harmless warning. `common.py` binds the driver to `127.0.0.1`. |
