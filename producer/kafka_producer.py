"""
kafka_producer.py - STEP 1 of the pipeline: publish smart-meter readings to Kafka.

Two data sources, same output format:

  --source csv  (default) replays the dataset we were given,
                data/energy_consumption_raw.csv: 8 sites x 3 devices, one reading
                per device per hour, 1-6 Nov 2026, deliberately dirty.
  --source sim  generates NEW readings with the same columns and the same kinds
                of dirt (daily load curve, evening peak, solar bell curve, ...).

Every message is ONE raw reading as JSON, with all values kept as the original
strings ("8.0", "N/A", "1793484000", ...). We do NOT clean anything here: cleaning
is NiFi's job (step 2). The producer only plays the role of the meters.

Message key = site_id. Kafka hashes the key to pick a partition, so all readings
of one site land in the same partition and keep their order.

Examples
  python producer/kafka_producer.py                      # replay CSV, 1 day ~ 2.4 min
  python producer/kafka_producer.py --speed 3600         # 1 simulated hour per second
  python producer/kafka_producer.py --source sim --duration 120
  python producer/kafka_producer.py --source sim --to-csv data/sim_history.csv --days 7
"""
import argparse
import csv
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CSV = os.path.join(PROJECT_DIR, "data", "energy_consumption_raw.csv")
SPIKE_LOG = os.path.join(PROJECT_DIR, "output", "injected_spikes.csv")

# Columns of a raw reading (same order as the CSV file we were given).
RAW_COLUMNS = ["reading_id", "timestamp", "site_id", "site_type", "city", "meter_id",
               "device_id", "device_name", "power_value", "power_unit", "energy_value",
               "energy_unit", "voltage_v", "solar_output_kwh", "outdoor_temp_c",
               "status", "notes"]

# Site catalogue, identical to the CSV dataset, so both sources look the same.
# (site_id, site_type, city, has_solar, [(device_name, typical_kw), ...])
SITES = [
    ("SITE-001", "Home",     "Cairo",      True,  [("AC", 1.4), ("Refrigerator", 0.12), ("Lights", 0.25)]),
    ("SITE-002", "Home",     "Giza",       False, [("Refrigerator", 0.12), ("TV", 0.12), ("Computer", 0.15)]),
    ("SITE-003", "Home",     "Alexandria", True,  [("Water Heater", 2.0), ("Refrigerator", 0.12), ("Lights", 0.25)]),
    ("SITE-004", "Home",     "Mansoura",   False, [("AC", 1.4), ("TV", 0.12), ("Washing Machine", 0.8)]),
    ("SITE-005", "Building", "Cairo",      True,  [("Central AC", 9.0), ("Elevator", 3.5), ("Office Lighting", 3.0)]),
    ("SITE-006", "Building", "Alexandria", False, [("Server Room", 5.7), ("Office Lighting", 3.0), ("Central AC", 9.0)]),
    ("SITE-007", "Factory",  "Tanta",      False, [("Industrial Motor", 14.0), ("Compressor", 7.0), ("Pump", 4.0)]),
    ("SITE-008", "Factory",  "Port Said",  True,  [("Industrial Motor", 14.0), ("Compressor", 7.0), ("Factory Lighting", 2.4)]),
]

# Dirty variants of device names, so NiFi has to map them back to one name.
NAME_VARIANTS = {
    "AC": ["ac", "A/C", "Air Conditioner"],
    "Refrigerator": ["Fridge", "Refrigrator", "refrigerator"],
    "Lights": ["Light", "lights"],
    "TV": ["tv", "Television"],
    "Computer": ["PC", "Laptop", "computer"],
    "Washing Machine": ["Washer", "washing machine"],
    "Water Heater": ["Boiler", "Water heater"],
    "Central AC": ["CentralAC", "Central A/C"],
    "Office Lighting": ["Office Light"],
    "Industrial Motor": ["Motor", "Ind. Motor"],
    "Compressor": ["compressor"],
    "Pump": ["Water Pump", "pump"],
    "Factory Lighting": ["Factory Light"],
    "Server Room": ["Servers", "Server room"],
    "Elevator": ["Lift"],
}

CAIRO = timezone(timedelta(hours=2))  # Egypt is UTC+2 in November (no DST)


# -----------------------------------------------------------------------------
# Source 1: replay the CSV file
# -----------------------------------------------------------------------------
def read_csv_rows(path, order):
    """Return the CSV rows as dicts of strings (missing cells become "").

    order="time": sort by the number in reading_id (R000001, R000002, ...), which
      follows the time of the reading. The file contains ~46 duplicate rows copied
      far EARLIER than their real time (e.g. a 6 Nov reading near the top). A real
      meter cannot send a reading from the future, so we replay in time order;
      the copies then sit next to the original and NiFi drops them as duplicates.
    order="file": send exactly in file order. Those early "future" rows push
      Spark's watermark days ahead and on-time data is dropped as late - useful
      to demonstrate what a watermark does (see docs/STUDY_GUIDE.md).
    """
    with open(path, newline="", encoding="utf-8") as f:
        # A few rows have fewer columns -> DictReader gives None; keep it a string.
        rows = [{col: (row.get(col) if row.get(col) is not None else "") for col in RAW_COLUMNS}
                for row in csv.DictReader(f)]
    if order == "time":
        digits = lambda r: int("".join(ch for ch in r["reading_id"] if ch.isdigit()) or 0)
        rows.sort(key=digits)            # stable sort: duplicates stay in their order
    return rows


# -----------------------------------------------------------------------------
# Source 2: simulate smart meters
# -----------------------------------------------------------------------------
def load_factor(device, hour):
    """Fraction (0..1.3) of a device's typical power at a given local hour.
    This is the daily load curve: evening peak for homes, office hours for
    buildings, shifts for factories, afternoon peak for AC."""
    if device in ("AC", "Central AC"):           # hot afternoon -> AC peak 12:00-19:00
        return 0.02 + 1.0 * max(0.0, math.sin(math.pi * (hour - 8) / 14)) if 8 <= hour <= 22 else 0.02
    if device == "Refrigerator":                  # compressor cycles on and off all day
        return random.choice([0.5, 0.8, 1.0, 1.1])
    if device == "Lights":                        # evening peak 18:00-23:00
        return 1.0 if 18 <= hour <= 23 else (0.25 if hour < 6 else 0.06)
    if device == "TV":
        return 1.0 if 18 <= hour <= 23 else (0.3 if 7 <= hour < 18 else 0.04)
    if device == "Computer":
        return 1.0 if 7 <= hour < 19 else 0.05
    if device == "Washing Machine":
        return 1.0 if hour in (10, 19) else 0.0
    if device == "Water Heater":
        return 1.0 if hour in (5, 6, 19, 20) else 0.0
    if device in ("Elevator", "Office Lighting"):
        return 1.0 if 7 <= hour < 19 else 0.05
    if device == "Server Room":                   # always on
        return 1.0
    if device in ("Industrial Motor", "Compressor", "Factory Lighting"):
        return 1.0 if 6 <= hour < 21 else 0.1     # day shift
    if device == "Pump":
        return 1.0 if hour % 6 < 3 else 0.1
    return 1.0


def solar_kwh(hour, has_solar):
    """Solar output for one hour: a bell curve between 06:00 and 18:00, peak at noon."""
    if not has_solar or not 6 <= hour <= 18:
        return 0.0
    return round(3.8 * math.exp(-((hour - 12) ** 2) / 8) * random.uniform(0.8, 1.0), 3)


def dirty_timestamp(local_dt):
    """Write the same instant in one of several formats, like different meters do."""
    r = random.random()
    if r < 0.70:
        return local_dt.strftime("%Y-%m-%d %H:%M:%S")             # local time, no zone
    if r < 0.80:
        return local_dt.isoformat()                               # ISO with +02:00
    if r < 0.90:
        return str(int(local_dt.timestamp() * 1000))              # epoch MILLIseconds
    if r < 0.95:
        return local_dt.strftime("%d/%m/%Y %H:%M")                # day/month/year
    return local_dt.strftime("%m/%d/%Y %I:%M %p")                 # US style with AM/PM


def simulate_rows(start, hours):
    """Yield simulated raw rows: every hour, one reading per device of every site."""
    counter = 1
    for h in range(hours):
        local_dt = start + timedelta(hours=h)
        hour = local_dt.hour
        temp = round(17 + 8 * math.sin(math.pi * (hour - 9) / 12) + random.uniform(-1, 1), 1)
        for site_id, site_type, city, has_solar, devices in SITES:
            solar = solar_kwh(hour, has_solar)
            nominal_v = 380.0 if site_type == "Factory" else 220.0
            for i, (device, typical_kw) in enumerate(devices, start=1):
                kw = typical_kw * load_factor(device, hour) * random.uniform(0.9, 1.1)
                kw = max(kw, 0.002)                               # standby power
                volt = nominal_v + random.uniform(-4, 4)
                if random.random() < 0.01:                        # rare sag / surge
                    volt = nominal_v * random.choice([0.85, 1.12])
                row = {
                    "reading_id": f"S{counter:06d}",
                    "timestamp": dirty_timestamp(local_dt),
                    "site_id": site_id if random.random() > 0.02 else site_id.lower(),
                    "site_type": site_type if random.random() > 0.05 else site_type.upper(),
                    "city": city,
                    "meter_id": "MTR" + site_id[-3:],
                    "device_id": f"DEV-{site_id[-3:]}-{i}",
                    "device_name": device,
                    "power_value": f"{kw * 1000:.1f}",            # most meters send Watts
                    "power_unit": "W",
                    "energy_value": f"{kw:.4f}",                  # 1 hour at kw -> kWh
                    "energy_unit": "kWh",
                    "voltage_v": f"{volt:.1f}",
                    "solar_output_kwh": f"{solar:.3f}" if has_solar else "",
                    "outdoor_temp_c": f"{temp}",
                    "status": "OK",
                    "notes": "",
                }
                counter += 1
                # --- deliberately dirty data, so NiFi has real ETL work ---
                if random.random() < 0.10:                        # power already in kW
                    row["power_value"], row["power_unit"] = f"{kw:.3f}", "kW"
                if random.random() < 0.08 and device in NAME_VARIANTS:
                    row["device_name"] = random.choice(NAME_VARIANTS[device])
                if random.random() < 0.02:                        # missing value
                    row["power_value"] = random.choice(["", "N/A", "null", "NaN"])
                if random.random() < 0.003:                       # negative value
                    row["power_value"] = f"-{kw * 1000:.1f}"
                yield row
                if random.random() < 0.02:                        # duplicate reading_id
                    yield dict(row)


def write_history_csv(path, days):
    """--to-csv: write several simulated days in the raw CSV format (for batch work)."""
    start = datetime(2026, 11, 1, 0, 0, tzinfo=CAIRO)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    n = 0
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RAW_COLUMNS)
        writer.writeheader()
        for row in simulate_rows(start, days * 24):
            writer.writerow(row)
            n += 1
    print(f"Wrote {n} simulated raw readings ({days} days) to {path}")


# -----------------------------------------------------------------------------
# Spike injection: ~2% of readings get 2-3x their power, and we LOG them so we
# can later check how many of them Spark detected.
# -----------------------------------------------------------------------------
def maybe_inject_spike(row, probability, spike_writer):
    try:
        value = float(row["power_value"])
    except ValueError:
        return row                       # missing / junk value: nothing to multiply
    if value <= 0 or random.random() >= probability:
        return row
    factor = round(random.uniform(2.0, 3.0), 2)
    row = dict(row)
    row["power_value"] = f"{value * factor:.3f}"   # notes untouched: the spike is "silent"
    spike_writer.writerow([row["reading_id"], row["device_id"], row["timestamp"],
                           row["power_value"], row["power_unit"], value, factor])
    return row


# -----------------------------------------------------------------------------
# main
# -----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Smart-meter producer -> Kafka energy-raw")
    parser.add_argument("--source", choices=["csv", "sim"], default="csv")
    parser.add_argument("--file", default=DEFAULT_CSV, help="CSV to replay (source=csv)")
    parser.add_argument("--order", choices=["time", "file"], default="time",
                        help="csv: replay in reading time order (default) or raw file order")
    parser.add_argument("--speed", type=float, default=600,
                        help="simulated seconds per real second (600 -> 1 day in 2.4 min)")
    parser.add_argument("--rate", type=float, default=200,
                        help="hard cap on messages per real second")
    parser.add_argument("--duration", type=float, default=0,
                        help="stop after N real seconds (0 = until the data ends; sim = 6 days)")
    parser.add_argument("--inject-spikes", type=float, default=0.02,
                        help="fraction of readings multiplied by 2-3x (0 to disable)")
    parser.add_argument("--to-csv", metavar="PATH",
                        help="sim only: write history to a CSV instead of Kafka")
    parser.add_argument("--days", type=int, default=7, help="days of history for --to-csv")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--topic", default=os.environ.get("TOPIC_RAW", "energy-raw"))
    parser.add_argument("--seed", type=int, default=42, help="random seed (repeatable runs)")
    parser.add_argument("--quiet", action="store_true", help="do not print every record")
    args = parser.parse_args()
    random.seed(args.seed)

    if args.to_csv:
        write_history_csv(args.to_csv, args.days)
        return

    # Both sources contain one reading per device per hour and there are
    # 24 devices, so 24 messages = 1 simulated hour. At --speed S, one
    # simulated hour lasts 3600/S real seconds.
    devices = sum(len(s[4]) for s in SITES)
    delay = max((3600.0 / devices) / args.speed, 1.0 / args.rate)

    if args.source == "csv":
        rows = read_csv_rows(args.file, args.order)
    else:
        rows = simulate_rows(datetime(2026, 11, 1, 0, 0, tzinfo=CAIRO), 6 * 24)

    # Course style producer: dict -> JSON -> bytes. Key = site_id (normalised
    # to upper case: the meter knows its own site even if the payload is dirty).
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        acks="all",            # wait until the broker has stored the message
        linger_ms=5,           # batch a few messages together (fewer requests)
    )

    os.makedirs(os.path.dirname(SPIKE_LOG), exist_ok=True)
    spike_file = open(SPIKE_LOG, "w", newline="")
    spike_writer = csv.writer(spike_file)
    spike_writer.writerow(["reading_id", "device_id", "timestamp", "power_value_sent",
                           "power_unit", "original_value", "factor"])

    sent, spikes, started = 0, 0, time.time()
    try:
        for row in rows:
            if args.duration and time.time() - started >= args.duration:
                break
            before = row["power_value"]
            row = maybe_inject_spike(row, args.inject_spikes, spike_writer)
            spikes += row["power_value"] != before
            key = (row["site_id"] or "UNKNOWN").strip().upper()
            producer.send(args.topic, key=key, value=row)
            sent += 1
            if not args.quiet:
                print(f"Sent [{key}] {row}")
            time.sleep(delay)
    except KeyboardInterrupt:
        print("\nStopped by user (Ctrl+C)")
    finally:
        producer.flush()       # make sure everything buffered is really sent
        producer.close()
        spike_file.close()
    print(f"\nDone: {sent} readings sent to '{args.topic}' in {time.time() - started:.0f}s, "
          f"{spikes} spikes injected (logged in {os.path.relpath(SPIKE_LOG, PROJECT_DIR)})")


if __name__ == "__main__":
    main()
