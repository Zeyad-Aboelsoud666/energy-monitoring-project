"""
nifi_flow.py - helper to deploy / start / stop / inspect the NiFi ETL flow
through NiFi's REST API (the same API the NiFi web UI uses behind the scenes).

Normal use (what team members run):
    python nifi/nifi_flow.py deploy      # upload nifi/energy_etl_flow.json, enable services, start
    python nifi/nifi_flow.py status      # FlowFiles in / out of every processor
    python nifi/nifi_flow.py stop        # stop all processors in the group
    python nifi/nifi_flow.py start
    python nifi/nifi_flow.py reset       # stop, empty queues, clear the duplicate cache

How the JSON was produced (you do NOT need to run this):
    python nifi/nifi_flow.py build       # creates the flow from the definitions below,
                                         # then exports it to nifi/energy_etl_flow.json

You can do everything here by hand in the UI as well - see nifi/README_NIFI.md.
The code below is a plain description of the flow: controller services,
processors (with their properties) and the connections between them.
"""
import json
import os
import sys
import time
import uuid

import requests
import urllib3

urllib3.disable_warnings()   # NiFi uses a self-signed HTTPS certificate on localhost

HERE = os.path.dirname(os.path.abspath(__file__))
NIFI = os.environ.get("NIFI_URL", "https://localhost:8443") + "/nifi-api"
USER = os.environ.get("NIFI_USER", "admin")
PASSWORD = os.environ.get("NIFI_PASSWORD", "energyNifi2026")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
GROUP_NAME = "Energy ETL"
FLOW_JSON = os.path.join(HERE, "energy_etl_flow.json")
CLIENT_ID = str(uuid.uuid4())

session = requests.Session()
session.verify = False


# -----------------------------------------------------------------------------
# Small REST helpers
# -----------------------------------------------------------------------------
def login():
    r = session.post(f"{NIFI}/access/token", data={"username": USER, "password": PASSWORD})
    r.raise_for_status()
    session.headers["Authorization"] = "Bearer " + r.text


def api(method, path, **kw):
    r = session.request(method, NIFI + path, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:800]}")
    return r.json() if r.text and r.headers.get("content-type", "").startswith("application/json") else r.text


def rev(version=0):
    return {"version": version, "clientId": CLIENT_ID}


def root_id():
    return api("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]


def find_group():
    """Return the 'Energy ETL' process group entity, or None."""
    for pg in api("GET", f"/process-groups/{root_id()}/process-groups")["processGroups"]:
        if pg["component"]["name"] == GROUP_NAME:
            return pg
    return None


def read(name):
    with open(os.path.join(HERE, name)) as f:
        return f.read()


# -----------------------------------------------------------------------------
# Flow definition (used by `build`)
# -----------------------------------------------------------------------------
RAW_SCHEMA = read("schemas/raw_reading.avsc")
CLEAN_SCHEMA = read("schemas/clean_reading.avsc")
REASON_SQL = read("sql/rejection_reason.sql").strip()
VALID_SQL = f"SELECT * FROM FLOWFILE\nWHERE ({REASON_SQL}) IS NULL"
INVALID_SQL = f"SELECT *, TRIM({REASON_SQL}) AS rejection_reason\nFROM FLOWFILE\nWHERE ({REASON_SQL}) IS NOT NULL"
TRANSFORM_SQL = read("sql/transform.sql")
FIX_UNITS_SQL = read("sql/fix_units.sql")
ISO_OUT = "yyyy-MM-dd'T'HH:mm:ss'Z'"          # output format: ISO-8601 in UTC


def to_utc(fmt):
    """Expression Language: parse the field with `fmt` as Cairo local time, write as UTC ISO."""
    return '${field.value:trim():toDate("' + fmt + '", "Africa/Cairo"):format("' + ISO_OUT + '", "GMT")}'


# Device-name dictionary for the lookup service: lower-case variant -> canonical name
DEVICE_NAMES = {
    "ac": "AC", "a/c": "AC", "air conditioner": "AC",
    "central ac": "Central AC", "centralac": "Central AC", "central a/c": "Central AC",
    "refrigerator": "Refrigerator", "refrigrator": "Refrigerator", "fridge": "Refrigerator",
    "lights": "Lights", "light": "Lights",
    "tv": "TV", "television": "TV",
    "computer": "Computer", "pc": "Computer", "laptop": "Computer",
    "washing machine": "Washing Machine", "washer": "Washing Machine",
    "water heater": "Water Heater", "boiler": "Water Heater",
    "office lighting": "Office Lighting", "office light": "Office Lighting",
    "industrial motor": "Industrial Motor", "motor": "Industrial Motor", "ind. motor": "Industrial Motor",
    "compressor": "Compressor",
    "pump": "Pump", "water pump": "Pump",
    "factory lighting": "Factory Lighting", "factory light": "Factory Lighting",
    "server room": "Server Room", "servers": "Server Room",
    "elevator": "Elevator", "lift": "Elevator",
    "hvac": "HVAC",
}

SERVICES = {
    # key: (type, properties)
    "Kafka Connection": ("org.apache.nifi.kafka.service.Kafka3ConnectionService", {
        "bootstrap.servers": KAFKA,
        "security.protocol": "PLAINTEXT",
    }),
    "Raw JSON Reader": ("org.apache.nifi.json.JsonTreeReader", {
        "Schema Access Strategy": "schema-text-property",
        "Schema Text": RAW_SCHEMA,
    }),
    "JSON Reader (schema from attribute)": ("org.apache.nifi.json.JsonTreeReader", {
        "Schema Access Strategy": "schema-text-property",
        "Schema Text": "${avro.schema}",
    }),
    "JSON Writer": ("org.apache.nifi.json.JsonRecordSetWriter", {
        "Schema Write Strategy": "full-schema-attribute",
        "Schema Access Strategy": "inherit-record-schema",
        "Output Grouping": "output-oneline",
    }),
    # Writer used by the transform step: it forces the output into the clean
    # schema (numbers become doubles/ints), i.e. the contract with Spark.
    "Clean JSON Writer": ("org.apache.nifi.json.JsonRecordSetWriter", {
        "Schema Write Strategy": "full-schema-attribute",
        "Schema Access Strategy": "schema-text-property",
        "Schema Text": CLEAN_SCHEMA,
        "Output Grouping": "output-oneline",
    }),
    # Writer used by both PublishKafka processors: each record becomes ONE Kafka
    # message, so we want exactly one JSON object per message, no separators.
    "Kafka Message Writer": ("org.apache.nifi.json.JsonRecordSetWriter", {
        "Schema Write Strategy": "no-schema",
        "Schema Access Strategy": "inherit-record-schema",
        "Output Grouping": "output-array",
    }),
    "Device Name Dictionary": ("org.apache.nifi.lookup.SimpleKeyValueLookupService", DEVICE_NAMES),
    "Dedup Cache Server": ("org.apache.nifi.distributed.cache.server.map.MapCacheServer", {
        "Port": "4557",
        "Maximum Cache Entries": "200000",
        "Eviction Strategy": "First In, First Out",
    }),
    "Dedup Cache Client": ("org.apache.nifi.distributed.cache.client.MapCacheClientService", {
        "Server Hostname": "localhost",
        "Server Port": "4557",
    }),
}

RECORD_IO = {"Record Reader": "@JSON Reader (schema from attribute)", "Record Writer": "@JSON Writer"}

PROCESSORS = {
    # key: (type, (x, y), properties, auto-terminated relationships, comment)
    "1 ConsumeKafka energy-raw": ("org.apache.nifi.kafka.processors.ConsumeKafka", (0, 0), {
        "Kafka Connection Service": "@Kafka Connection",
        "Group ID": "nifi-etl",
        "Topics": "energy-raw",
        "auto.offset.reset": "earliest",
        "Processing Strategy": "RECORD",
        "Record Reader": "@Raw JSON Reader",
        "Record Writer": "@JSON Writer",
        "Output Strategy": "USE_VALUE",
    }, [], "Reads raw readings from Kafka topic energy-raw as consumer group nifi-etl. "
           "RECORD strategy: many Kafka messages become one FlowFile with many records."),

    "2 UpdateRecord - normalize timestamps": ("org.apache.nifi.processors.standard.UpdateRecord", (0, 200), {
        **RECORD_IO,
        "Replacement Value Strategy": "literal-value",
        # Each property only touches records whose timestamp matches its pattern.
        "/timestamp[matchesRegex(., '[0-9]{10}')]":
            '${field.value:toNumber():multiply(1000):format("' + ISO_OUT + '", "GMT")}',
        "/timestamp[matchesRegex(., '[0-9]{13}')]":
            '${field.value:toNumber():format("' + ISO_OUT + '", "GMT")}',
        "/timestamp[matchesRegex(., '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([+-][0-9]{2}:[0-9]{2}|Z)')]":
            '${field.value:toDate("yyyy-MM-dd\'T\'HH:mm:ssXXX"):format("' + ISO_OUT + '", "GMT")}',
        "/timestamp[matchesRegex(., '[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}')]":
            to_utc("yyyy-MM-dd HH:mm:ss"),
        "/timestamp[matchesRegex(., '[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}')]":
            to_utc("yyyy/MM/dd HH:mm"),
        "/timestamp[matchesRegex(., '[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}')]":
            to_utc("dd/MM/yyyy HH:mm"),
        "/timestamp[matchesRegex(., '[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2} [AP]M')]":
            to_utc("MM/dd/yyyy hh:mm a"),
        "/etl_processed_at": '${now():format("' + ISO_OUT + '", "GMT")}',
    }, [], "Converts the 6 timestamp formats (epoch s/ms, ISO with offset, Cairo local time in "
           "4 layouts) to ISO-8601 UTC. Adds etl_processed_at."),

    "3 UpdateRecord - standardize text": ("org.apache.nifi.processors.standard.UpdateRecord", (0, 400), {
        **RECORD_IO,
        "Replacement Value Strategy": "record-path-value",
        "/site_id": "toUpperCase(trim(/site_id))",
        "/site_type": "toLowerCase(trim(/site_type))",
        "/city": "toLowerCase(replaceRegex(/city, '\\s', ''))",
        "/power_value": "trim(/power_value)",
        "/power_unit": "toLowerCase(trim(/power_unit))",
        "/energy_value": "trim(/energy_value)",
        "/energy_unit": "toLowerCase(trim(/energy_unit))",
        "/voltage_v": "trim(/voltage_v)",
        "/solar_output_kwh": "trim(/solar_output_kwh)",
        "/outdoor_temp_c": "trim(/outdoor_temp_c)",
        "/status": "toUpperCase(trim(/status))",
    }, [], "Trims spaces and fixes upper/lower case so later steps can compare values."),

    "4 LookupRecord - canonical device name": ("org.apache.nifi.processors.standard.LookupRecord", (0, 600), {
        **RECORD_IO,
        "Lookup Service": "@Device Name Dictionary",
        "Routing Strategy": "route-to-success",
        "Record Result Contents": "insert-entire-record",
        "Result RecordPath": "/device_canonical",
        "key": "toLowerCase(trim(/device_name))",
    }, [], "Looks up the lower-case device name in the dictionary and writes the canonical "
           "name to device_canonical (stays null if unknown -> rejected in step 5)."),

    "5 QueryRecord - fix unit labels": ("org.apache.nifi.processors.standard.QueryRecord", (0, 800), {
        **RECORD_IO,
        "Include Zero Record FlowFiles": "false",
        "fixed": FIX_UNITS_SQL,
    }, ["original"], "Cross-checks power unit against the energy counter: '3.000 kW' with "
                     "0.0030 kWh in the hour is really 3 W, so the unit becomes 'w'."),

    "6 QueryRecord - validate": ("org.apache.nifi.processors.standard.QueryRecord", (0, 1000), {
        **RECORD_IO,
        "Include Zero Record FlowFiles": "false",
        "valid": VALID_SQL,
        "invalid": INVALID_SQL,
    }, ["original"], "SQL validation. 'invalid' adds a rejection_reason column."),

    "7 DeduplicateRecord - reading_id": ("org.apache.nifi.processors.standard.DeduplicateRecord", (0, 1200), {
        **RECORD_IO,
        "Deduplication Strategy": "multiple",
        "Distributed Map Cache Client": "@Dedup Cache Client",
        "Cache Entry Identifier": "true",
        "Include Zero Record FlowFiles": "false",
        "Record Hashing Algorithm": "none",
        "reading_id": "/reading_id",
    }, ["original"], "Remembers every reading_id in the map cache; a reading_id seen before goes to 'duplicate'."),

    "8 UpdateRecord - local time fields": ("org.apache.nifi.processors.standard.UpdateRecord", (0, 1400), {
        **RECORD_IO,
        "Replacement Value Strategy": "record-path-value",
        "/hour_of_day": "format(toDate(/timestamp, \"yyyy-MM-dd'T'HH:mm:ss'Z'\", 'GMT'), 'H', 'Africa/Cairo')",
        "/day_of_week": "format(toDate(/timestamp, \"yyyy-MM-dd'T'HH:mm:ss'Z'\", 'GMT'), 'EEEE', 'Africa/Cairo')",
    }, [], "Adds hour_of_day and day_of_week in Cairo local time (peak hours are a local-time idea)."),

    "9 QueryRecord - transform & enrich": ("org.apache.nifi.processors.standard.QueryRecord", (0, 1600), {
        "Record Reader": "@JSON Reader (schema from attribute)",
        "Record Writer": "@Clean JSON Writer",
        "Include Zero Record FlowFiles": "false",
        "clean": TRANSFORM_SQL,
    }, ["original"], "W->kW, Wh->kWh, rounding, canonical names, voltage_status, net_grid_kw, is_peak_hour."),

    "10 PublishKafka energy-clean": ("org.apache.nifi.kafka.processors.PublishKafka", (0, 1800), {
        "Kafka Connection Service": "@Kafka Connection",
        "Topic Name": "energy-clean",
        "Record Reader": "@JSON Reader (schema from attribute)",
        "Record Writer": "@Kafka Message Writer",
        "Message Key Field": "site_id",
        "Transactions Enabled": "false",
    }, ["success"], "One Kafka message per clean record, key = site_id."),

    "Tag duplicates": ("org.apache.nifi.processors.standard.UpdateRecord", (650, 1200), {
        **RECORD_IO,
        "Replacement Value Strategy": "literal-value",
        "/rejection_reason": "duplicate_reading_id",
    }, [], "Adds rejection_reason = duplicate_reading_id."),

    "Tag processing failures": ("org.apache.nifi.processors.standard.UpdateRecord", (-650, 1000), {
        **RECORD_IO,
        "Replacement Value Strategy": "literal-value",
        "/rejection_reason": "processing_failure",
    }, [], "Records whose FlowFile failed in a processor are rejected with reason processing_failure."),

    "PublishKafka energy-rejected": ("org.apache.nifi.kafka.processors.PublishKafka", (650, 1450), {
        "Kafka Connection Service": "@Kafka Connection",
        "Topic Name": "energy-rejected",
        "Record Reader": "@JSON Reader (schema from attribute)",
        "Record Writer": "@Kafka Message Writer",
        "Message Key Field": "site_id",
        "Transactions Enabled": "false",
    }, ["success"], "Rejected records (with rejection_reason) go to energy-rejected."),
}

FUNNEL = ("Dead letter", (-650, 1300))

CONNECTIONS = [
    # (source, relationships, destination)
    ("1 ConsumeKafka energy-raw", ["success"], "2 UpdateRecord - normalize timestamps"),
    # a Kafka message that is not even valid JSON cannot get a rejection_reason field,
    # so it waits in the "Dead letter" queue where you can inspect it in the UI
    ("1 ConsumeKafka energy-raw", ["parse failure"], "Dead letter"),
    ("2 UpdateRecord - normalize timestamps", ["success"], "3 UpdateRecord - standardize text"),
    ("3 UpdateRecord - standardize text", ["success"], "4 LookupRecord - canonical device name"),
    ("4 LookupRecord - canonical device name", ["success"], "5 QueryRecord - fix unit labels"),
    ("5 QueryRecord - fix unit labels", ["fixed"], "6 QueryRecord - validate"),
    ("6 QueryRecord - validate", ["valid"], "7 DeduplicateRecord - reading_id"),
    ("6 QueryRecord - validate", ["invalid"], "PublishKafka energy-rejected"),
    ("7 DeduplicateRecord - reading_id", ["non-duplicate"], "8 UpdateRecord - local time fields"),
    ("7 DeduplicateRecord - reading_id", ["duplicate"], "Tag duplicates"),
    ("Tag duplicates", ["success"], "PublishKafka energy-rejected"),
    ("8 UpdateRecord - local time fields", ["success"], "9 QueryRecord - transform & enrich"),
    ("9 QueryRecord - transform & enrich", ["clean"], "10 PublishKafka energy-clean"),
    # failures of the record processors -> tagged and published as rejected
    *[(p, ["failure"], "Tag processing failures") for p in [
        "2 UpdateRecord - normalize timestamps", "3 UpdateRecord - standardize text",
        "4 LookupRecord - canonical device name", "5 QueryRecord - fix unit labels",
        "6 QueryRecord - validate",
        "7 DeduplicateRecord - reading_id", "8 UpdateRecord - local time fields",
        "9 QueryRecord - transform & enrich", "Tag duplicates"]],
    ("Tag processing failures", ["success"], "PublishKafka energy-rejected"),
    ("Tag processing failures", ["failure"], "Dead letter"),
    # Kafka publish failures loop back to the same processor = automatic retry
    ("10 PublishKafka energy-clean", ["failure"], "10 PublishKafka energy-clean"),
    ("PublishKafka energy-rejected", ["failure"], "PublishKafka energy-rejected"),
]


def build():
    """Create the flow in NiFi from the definitions above and export it to JSON."""
    existing = find_group()
    if existing:
        delete_group(existing)
    pg = api("POST", f"/process-groups/{root_id()}/process-groups", json={
        "revision": rev(), "component": {"name": GROUP_NAME, "position": {"x": 0, "y": 0},
                                         "comments": "Steps 2-3: Kafka energy-raw -> ETL -> Kafka energy-clean / energy-rejected"}})
    pg_id = pg["id"]
    ids = {}

    def resolve(props):
        # "@Name" means "the id of the controller service called Name"
        return {k: (ids[v[1:]] if isinstance(v, str) and v.startswith("@") else v) for k, v in props.items()}

    for name, (typ, props) in SERVICES.items():
        cs = api("POST", f"/process-groups/{pg_id}/controller-services", json={
            "revision": rev(), "component": {"type": typ, "name": name}})
        ids[name] = cs["id"]
        api("PUT", f"/controller-services/{cs['id']}", json={
            "revision": cs["revision"], "component": {"id": cs["id"], "properties": resolve(props)}})

    for name, (typ, (x, y), props, auto_term, comment) in PROCESSORS.items():
        p = api("POST", f"/process-groups/{pg_id}/processors", json={
            "revision": rev(), "component": {"type": typ, "name": name, "position": {"x": x, "y": y}}})
        ids[name] = p["id"]
        api("PUT", f"/processors/{p['id']}", json={
            "revision": p["revision"], "component": {
                "id": p["id"],
                "config": {"properties": resolve(props), "autoTerminatedRelationships": auto_term,
                           "comments": comment, "schedulingPeriod": "1 sec" if "Consume" in name else "0 sec"}}})

    f = api("POST", f"/process-groups/{pg_id}/funnels", json={
        "revision": rev(), "component": {"position": {"x": FUNNEL[1][0], "y": FUNNEL[1][1]}}})
    ids[FUNNEL[0]] = f["id"]

    for src, rels, dst in CONNECTIONS:
        s_type = "FUNNEL" if src == FUNNEL[0] else "PROCESSOR"
        d_type = "FUNNEL" if dst == FUNNEL[0] else "PROCESSOR"
        comp = {"source": {"id": ids[src], "groupId": pg_id, "type": s_type},
                "destination": {"id": ids[dst], "groupId": pg_id, "type": d_type},
                "selectedRelationships": rels,
                "backPressureObjectThreshold": 10000, "backPressureDataSizeThreshold": "1 GB"}
        if src == dst:  # self-loop: draw it as a small bend to the right
            sx, sy = PROCESSORS[src][1]
            comp["bends"] = [{"x": sx + 420, "y": sy + 20}, {"x": sx + 420, "y": sy + 80}]
        api("POST", f"/process-groups/{pg_id}/connections", json={"revision": rev(), "component": comp})

    export(pg_id)
    print(f"Built process group '{GROUP_NAME}' ({pg_id}) and exported {FLOW_JSON}")
    return pg_id


def export(pg_id):
    flow = api("GET", f"/process-groups/{pg_id}/download")
    with open(FLOW_JSON, "w") as f:
        json.dump(flow if isinstance(flow, dict) else json.loads(flow), f, indent=2)


# -----------------------------------------------------------------------------
# Deploy / run-state commands
# -----------------------------------------------------------------------------
def set_services(pg_id, state):
    api("PUT", f"/flow/process-groups/{pg_id}/controller-services", json={"id": pg_id, "state": state})
    for _ in range(60):   # wait until every service reached the state
        svcs = api("GET", f"/flow/process-groups/{pg_id}/controller-services")["controllerServices"]
        if all(s["component"]["state"] == state for s in svcs):
            return
        time.sleep(1)
    raise RuntimeError(f"controller services did not become {state}: " +
                       ", ".join(f"{s['component']['name']}={s['component']['state']} "
                                 f"{s['component'].get('validationErrors', '')}" for s in svcs))


def set_processors(pg_id, state):
    api("PUT", f"/flow/process-groups/{pg_id}", json={"id": pg_id, "state": state})


def delete_group(pg):
    pg_id = pg["id"]
    set_processors(pg_id, "STOPPED")
    time.sleep(2)
    empty_queues(pg_id)
    set_services(pg_id, "DISABLED")
    fresh = api("GET", f"/process-groups/{pg_id}")
    api("DELETE", f"/process-groups/{pg_id}",
        params={"version": fresh["revision"]["version"], "clientId": CLIENT_ID})


def empty_queues(pg_id):
    req = api("POST", f"/process-groups/{pg_id}/empty-all-connections-requests")
    rid = req["dropRequest"]["id"]
    for _ in range(30):
        st = api("GET", f"/process-groups/{pg_id}/empty-all-connections-requests/{rid}")
        if st["dropRequest"]["finished"]:
            break
        time.sleep(0.5)
    api("DELETE", f"/process-groups/{pg_id}/empty-all-connections-requests/{rid}")


def deploy():
    """Upload nifi/energy_etl_flow.json as the 'Energy ETL' group and start it."""
    existing = find_group()
    if existing:
        print("Replacing existing 'Energy ETL' group")
        delete_group(existing)
    with open(FLOW_JSON, "rb") as f:
        pg = api("POST", f"/process-groups/{root_id()}/process-groups/upload", files={
            "file": ("energy_etl_flow.json", f, "application/json")},
            data={"groupName": GROUP_NAME, "positionX": "0", "positionY": "0", "clientId": CLIENT_ID})
    pg_id = pg["id"]
    start(pg_id)
    print(f"Deployed and started '{GROUP_NAME}'. Open {NIFI.replace('/nifi-api', '/nifi')}")


def start(pg_id=None):
    pg_id = pg_id or find_group()["id"]
    set_services(pg_id, "ENABLED")
    set_processors(pg_id, "RUNNING")
    print("Flow running")


def stop(pg_id=None):
    pg_id = pg_id or find_group()["id"]
    set_processors(pg_id, "STOPPED")
    print("Processors stopped (controller services stay enabled)")


def reset():
    """Stop the flow, empty all queues and clear the dedup cache (restart its services)."""
    pg_id = find_group()["id"]
    set_processors(pg_id, "STOPPED")
    time.sleep(2)
    empty_queues(pg_id)
    set_services(pg_id, "DISABLED")      # the map cache lives in memory -> disabling clears it
    print("Stopped, queues emptied, duplicate cache cleared. Run `start` (after resetting offsets).")


def status():
    pg = find_group()
    if not pg:
        print("No 'Energy ETL' group in NiFi. Run: python nifi/nifi_flow.py deploy")
        return
    st = api("GET", f"/flow/process-groups/{pg['id']}/status", params={"recursive": "false"})
    snap = st["processGroupStatus"]["aggregateSnapshot"]
    print(f"{'processor':45} {'state':8} {'in (5 min)':>14} {'out (5 min)':>14}")
    for p in sorted(snap["processorStatusSnapshots"], key=lambda p: p["processorStatusSnapshot"]["name"]):
        s = p["processorStatusSnapshot"]
        print(f"{s['name']:45} {s['runStatus']:8} {s['input']:>14} {s['output']:>14}")
    queued = [(c["connectionStatusSnapshot"]["sourceName"], c["connectionStatusSnapshot"]["queued"])
              for c in snap["connectionStatusSnapshots"]
              if c["connectionStatusSnapshot"]["queuedCount"] != "0"]
    print("queued:", queued or "nothing")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "status"
    login()
    {"build": build, "deploy": deploy, "start": start, "stop": stop,
     "reset": reset, "status": status}[command]()
