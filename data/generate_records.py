#!/usr/bin/env python3
"""
CDR Data Generator
Generates 2,000,000+ Call Detail Records with a 'whale caller' (>=10% of records).
Output: /data/cdr_data.csv
"""

import random
import csv
import os
import sys
from datetime import datetime, timedelta

OUTPUT_FILE = "/data/cdr_data.csv"
TOTAL_RECORDS = 2_100_000
WHALE_FRACTION = 0.12          # 12% → 252,000 records for the whale caller
WHALE_CALLER_ID = "WHALE_USER_0001"

CALL_TYPES = ["VOICE", "SMS", "DATA"]
CALL_TYPE_WEIGHTS = [0.55, 0.30, 0.15]

NUM_REGULAR_CALLERS = 5_000
NUM_RECEIVERS = 8_000
NUM_TOWERS = 200

BASE_TS = datetime(2024, 1, 1, 0, 0, 0)
DATE_RANGE_SECONDS = 365 * 24 * 3600   # 1 year spread


def random_ts():
    offset = random.randint(0, DATE_RANGE_SECONDS)
    return (BASE_TS + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%S")


def random_duration(call_type):
    if call_type == "VOICE":
        return max(1, int(random.expovariate(1 / 180)))   # avg ~3 min
    elif call_type == "SMS":
        return random.randint(1, 5)
    else:
        return random.randint(60, 3600)


def random_charge(call_type, duration):
    if call_type == "VOICE":
        return round(duration * 0.02 + random.uniform(0, 0.5), 4)
    elif call_type == "SMS":
        return round(random.uniform(0.05, 0.20), 4)
    else:
        return round(duration * 0.005 + random.uniform(0, 1.0), 4)


def generate_caller_id(idx):
    return f"USER_{idx:07d}"


def generate_receiver_id(idx):
    return f"RECV_{idx:07d}"


def generate_tower_id(idx):
    return f"TOWER_{idx:04d}"


def main():
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    whale_records = int(TOTAL_RECORDS * WHALE_FRACTION)
    regular_records = TOTAL_RECORDS - whale_records

    regular_callers = [generate_caller_id(i) for i in range(1, NUM_REGULAR_CALLERS + 1)]
    receivers = [generate_receiver_id(i) for i in range(1, NUM_RECEIVERS + 1)]
    towers = [generate_tower_id(i) for i in range(1, NUM_TOWERS + 1)]

    print(f"[CDR Generator] Writing {TOTAL_RECORDS:,} records to {OUTPUT_FILE}")
    print(f"[CDR Generator] Whale caller: {WHALE_CALLER_ID} ({whale_records:,} records = {WHALE_FRACTION*100:.0f}%)")

    written = 0
    with open(OUTPUT_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["caller_id", "receiver_id", "duration_sec", "tower_id",
                         "timestamp", "call_type", "charge_amount"])

        # ── Whale caller records ────────────────────────────────────────────
        for _ in range(whale_records):
            call_type = random.choices(CALL_TYPES, weights=CALL_TYPE_WEIGHTS, k=1)[0]
            duration = random_duration(call_type)
            writer.writerow([
                WHALE_CALLER_ID,
                random.choice(receivers),
                duration,
                random.choice(towers),
                random_ts(),
                call_type,
                random_charge(call_type, duration),
            ])
            written += 1
            if written % 200_000 == 0:
                print(f"[CDR Generator] Written {written:,} records...", flush=True)

        # ── Regular caller records ──────────────────────────────────────────
        for _ in range(regular_records):
            caller = random.choice(regular_callers)
            call_type = random.choices(CALL_TYPES, weights=CALL_TYPE_WEIGHTS, k=1)[0]
            duration = random_duration(call_type)
            writer.writerow([
                caller,
                random.choice(receivers),
                duration,
                random.choice(towers),
                random_ts(),
                call_type,
                random_charge(call_type, duration),
            ])
            written += 1
            if written % 200_000 == 0:
                print(f"[CDR Generator] Written {written:,} records...", flush=True)

    print(f"[CDR Generator] Done! Total records written: {written:,}")
    print(f"[CDR Generator] File: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
