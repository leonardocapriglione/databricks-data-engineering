"""Synthetic e-commerce data generator.

Produces two CSV files (customers, orders) with deliberately injected data
quality problems so the Silver layer has something real to clean:

* duplicated orders (re-delivered events with a later ``updated_at``)
* orders without a customer
* negative amounts
* unknown statuses
* unparseable timestamps

All values are random and fictional. No real customer data is used.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

COUNTRIES = ["BR", "US", "DE", "PT", "GB", "CA"]
STATUSES = ["completed", "completed", "completed", "cancelled", "refunded", "pending"]


def generate(out_dir: str | Path, n_customers: int = 500, n_orders: int = 5000, seed: int = 42) -> dict:
    rng = random.Random(seed)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    start = datetime(2025, 1, 1)

    # --- customers -------------------------------------------------------
    customers = []
    for i in range(1, n_customers + 1):
        signup = start + timedelta(days=rng.randint(0, 300))
        customers.append(
            {
                "customer_id": f"C{i:05d}",
                "email": f"  User{i}@Example.COM " if i % 17 == 0 else f"user{i}@example.com",
                "country": rng.choice(COUNTRIES),
                "signup_date": signup.strftime("%Y-%m-%d"),
                "updated_at": signup.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    # A few customers are re-delivered with a newer country (latest record must win).
    for c in rng.sample(customers, k=max(1, n_customers // 50)):
        newer = dict(c)
        newer["country"] = rng.choice(COUNTRIES)
        newer["updated_at"] = (datetime.fromisoformat(c["updated_at"]) + timedelta(days=30)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        customers.append(newer)

    # --- orders ----------------------------------------------------------
    orders = []
    for i in range(1, n_orders + 1):
        ts = start + timedelta(days=rng.randint(0, 360), seconds=rng.randint(0, 86_399))
        orders.append(
            {
                "order_id": f"O{i:07d}",
                "customer_id": f"C{rng.randint(1, n_customers):05d}",
                "order_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "status": rng.choice(STATUSES),
                "amount": f"{rng.uniform(5, 500):.2f}",
                "currency": "USD",
                "updated_at": ts.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    injected = {"duplicates": 0, "null_customer": 0, "negative_amount": 0, "bad_status": 0, "bad_ts": 0}
    for row in orders:
        roll = rng.random()
        if roll < 0.02:
            row["customer_id"] = ""
            injected["null_customer"] += 1
        elif roll < 0.04:
            row["amount"] = f"-{row['amount']}"
            injected["negative_amount"] += 1
        elif roll < 0.06:
            row["status"] = "unknown_status"
            injected["bad_status"] += 1
        elif roll < 0.07:
            row["order_ts"] = "not-a-timestamp"
            injected["bad_ts"] += 1

    for row in rng.sample(orders, k=max(1, n_orders // 30)):
        dup = dict(row)
        dup["updated_at"] = "2026-01-15 00:00:00"  # later delivery of the same order
        orders.append(dup)
        injected["duplicates"] += 1

    rng.shuffle(orders)
    _write_csv(out / "customers.csv", customers)
    _write_csv(out / "orders.csv", orders)
    return {"customers": len(customers), "orders": len(orders), "injected": injected}


def _write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate synthetic e-commerce CSV data.")
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--orders", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print(generate(args.out, args.customers, args.orders, args.seed))
