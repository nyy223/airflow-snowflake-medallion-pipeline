"""
Source 1: Hourly CSV file source — "orders" data
--------------------------------------------------
Simulates an e-commerce system that dumps a new CSV file every hour
containing that hour's orders. Run once manually to generate a single
hour's file, or run in a loop (via cron/Airflow) to keep producing new
files.

Usage:
    python generate_orders.py                 # generate ONE file for "now"
    python generate_orders.py --backfill 72    # generate 72 hourly files
                                                  going back from now (for
                                                  testing backfill logic)
    python generate_orders.py --loop           # generate a new file every
                                                  hour, forever (Ctrl+C to stop)
"""

import argparse
import csv
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "include", "data", "incoming", "orders")
PRODUCTS = [f"P{100+i}" for i in range(30)]
CUSTOMERS = [f"C{1000+i}" for i in range(500)]
STATUS = ["PLACED", "PAID", "SHIPPED", "CANCELLED"]
STATUS_WEIGHTS = [0.4, 0.35, 0.2, 0.05]


def generate_orders_for_hour(hour_start: datetime, min_rows=20, max_rows=80):
    rows = []
    n = random.randint(min_rows, max_rows)
    for _ in range(n):
        order_time = hour_start + timedelta(minutes=random.randint(0, 59),
                                             seconds=random.randint(0, 59))
        row = {
            "order_id": str(uuid.uuid4()),
            "customer_id": random.choice(CUSTOMERS),
            "product_id": random.choice(PRODUCTS),
            "quantity": random.randint(1, 5),
            "unit_price": round(random.uniform(5, 300), 2),
            "status": random.choices(STATUS, weights=STATUS_WEIGHTS)[0],
            "order_timestamp": order_time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        }
        # simulate real-world messiness: occasional missing quantity (~2%)
        if random.random() < 0.02:
            row["quantity"] = ""
        rows.append(row)
    return rows


def write_csv(hour_start: datetime, rows):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    filename = f"orders_{hour_start.strftime('%Y%m%d_%H00')}.csv"
    filepath = os.path.join(OUTPUT_DIR, filename)
    with open(filepath, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "order_id", "customer_id", "product_id", "quantity",
            "unit_price", "status", "order_timestamp"
        ])
        writer.writeheader()
        writer.writerows(rows)
    print(f"[orders] wrote {len(rows)} rows -> {filepath}")
    return filepath


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backfill", type=int, default=0,
                         help="generate N hourly files going back from now")
    parser.add_argument("--loop", action="store_true",
                         help="keep generating a new file every hour")
    args = parser.parse_args()

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)

    if args.backfill:
        for i in range(args.backfill, 0, -1):
            hour = now - timedelta(hours=i)
            rows = generate_orders_for_hour(hour)
            write_csv(hour, rows)
        return

    if args.loop:
        while True:
            hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
            rows = generate_orders_for_hour(hour)
            write_csv(hour, rows)
            time.sleep(3600)
        return

    # default: single file for current hour
    rows = generate_orders_for_hour(now)
    write_csv(now, rows)


if __name__ == "__main__":
    main()
