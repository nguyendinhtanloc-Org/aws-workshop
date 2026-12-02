#!/usr/bin/env python3
"""Seed a deterministic multi-status order cohort into MinIO Bronze and refresh Silver/Gold.

Covers all five lifecycle patterns so Gold KPIs (FADR, Return Rate, Lead Time, COD, Fees)
and Two-Level State Machine rules (retry attempt 2 + stale event immunity) can be verified live.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.append(str(ROOT / "src"))

from shared.trino_client import execute_sql  # noqa: E402

FLOW_PATTERN = (
    "happy_path",
    "happy_path",
    "happy_path",
    "happy_path",
    "happy_path",
    "happy_path",
    "retry_delivery",
    "retry_delivery",
    "return_to_sender",
    "return_to_sender",
    "cancelled_early",
    "in_progress",
)

PROVINCE_IDS = (202, 201, 203, 205)


def build_demo_events(day: str, count: int = 12) -> list[tuple[str, dict[str, Any]]]:
    """Build deterministic (message_id, normalized_order) events for a given ISO date."""
    base_dt = datetime.fromisoformat(f"{day}T08:00:00+00:00")
    events: list[tuple[str, dict[str, Any]]] = []

    for idx in range(1, count + 1):
        flow = FLOW_PATTERN[(idx - 1) % len(FLOW_PATTERN)]
        code = f"DEMO-LH-{day.replace('-', '')}-{idx:03d}"
        province_id = PROVINCE_IDS[(idx - 1) % len(PROVINCE_IDS)]
        created_at = base_dt + timedelta(minutes=idx * 5)
        common: dict[str, Any] = {
            "order_code": code,
            "client_order_code": f"CLIENT-{code}",
            "created_at": created_at.isoformat(),
            "weight": 500 + (idx % 5) * 250,
            "shipping_fee": 25000 + (idx % 4) * 5000,
            "cod_amount": 0 if flow == "cancelled_early" else 100000 + idx * 25000,
            "to_name": f"Khach hang demo {idx}",
            "to_phone": f"090100{idx:04d}",
            "to_address": f"So {idx} Duong Mau, TP.HCM",
            "to_province_id": province_id,
            "to_district_id": 1442 + (idx % 4),
        }

        if flow == "happy_path":
            delivered_at = created_at + timedelta(hours=6 + (idx % 6))
            events.append((
                f"{code}:delivered",
                {
                    **common,
                    "status": "delivered",
                    "event_type": "switch_status",
                    "updated_at": delivered_at.isoformat(),
                    "delivered_at": delivered_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivering", "updated_date": (created_at + timedelta(hours=2)).isoformat()},
                        {"status": "delivered", "updated_date": delivered_at.isoformat()},
                    ],
                },
            ))
        elif flow == "retry_delivery":
            fail_at = created_at + timedelta(hours=4)
            delivered_at = created_at + timedelta(hours=14)
            # 1) First attempt fails (attempt=1)
            events.append((
                f"{code}:fail1",
                {
                    **common,
                    "status": "delivery_fail",
                    "event_type": "switch_status",
                    "updated_at": fail_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivering", "updated_date": (created_at + timedelta(hours=2)).isoformat()},
                        {"status": "delivery_fail", "updated_date": fail_at.isoformat()},
                    ],
                },
            ))
            # 2) Second attempt succeeds (attempt=2, terminal)
            events.append((
                f"{code}:delivered2",
                {
                    **common,
                    "status": "delivered",
                    "event_type": "switch_status",
                    "updated_at": delivered_at.isoformat(),
                    "delivered_at": delivered_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivering", "updated_date": (created_at + timedelta(hours=2)).isoformat()},
                        {"status": "delivery_fail", "updated_date": fail_at.isoformat()},
                        {"status": "delivering", "updated_date": (created_at + timedelta(hours=10)).isoformat()},
                        {"status": "delivered", "updated_date": delivered_at.isoformat()},
                    ],
                },
            ))
            # 3) Late/stale non-terminal event arriving with newer clock-skewed timestamp; must NOT overwrite delivered
            events.append((
                f"{code}:stale_fail",
                {
                    **common,
                    "status": "delivery_fail",
                    "event_type": "switch_status",
                    "updated_at": (delivered_at + timedelta(minutes=15)).isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivery_fail", "updated_date": fail_at.isoformat()},
                    ],
                },
            ))
        elif flow == "return_to_sender":
            fail_at = created_at + timedelta(hours=5)
            returned_at = created_at + timedelta(hours=20)
            events.append((
                f"{code}:returned",
                {
                    **common,
                    "status": "returned",
                    "event_type": "switch_status",
                    "updated_at": returned_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivery_fail", "updated_date": fail_at.isoformat()},
                        {"status": "returning", "updated_date": (created_at + timedelta(hours=12)).isoformat()},
                        {"status": "returned", "updated_date": returned_at.isoformat()},
                    ],
                },
            ))
        elif flow == "cancelled_early":
            cancel_at = created_at + timedelta(hours=1)
            events.append((
                f"{code}:cancel",
                {
                    **common,
                    "status": "cancel",
                    "event_type": "switch_status",
                    "updated_at": cancel_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "cancel", "updated_date": cancel_at.isoformat()},
                    ],
                },
            ))
        else:  # in_progress
            transit_at = created_at + timedelta(hours=3)
            events.append((
                f"{code}:delivering",
                {
                    **common,
                    "status": "delivering",
                    "event_type": "switch_status",
                    "updated_at": transit_at.isoformat(),
                    "log": [
                        {"status": "ready_to_pick", "updated_date": created_at.isoformat()},
                        {"status": "delivering", "updated_date": transit_at.isoformat()},
                    ],
                },
            ))

    return events


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        default="2026-11-30",
        help="ISO created_date for the demo cohort (default: 2026-11-30)",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=12,
        help="number of demo orders to seed (default: 12)",
    )
    args = parser.parse_args()

    os.environ.setdefault("MINIO_ENDPOINT", "http://localhost:9000")
    os.environ.setdefault("MINIO_ACCESS_KEY", "admin")
    os.environ.setdefault("MINIO_SECRET_KEY", "password123")
    os.environ.setdefault("MINIO_BRONZE_BUCKET", "ghn-analytics-bronze")
    os.environ.setdefault("TRINO_ENDPOINT", "http://localhost:8080")
    bucket = os.environ["MINIO_BRONZE_BUCKET"]

    sys.path.insert(0, str(ROOT / "src" / "lambda" / "processor"))
    from bronze import write_order

    events = build_demo_events(args.date, args.count)
    ingest_iso = datetime.now(UTC).isoformat()
    for message_id, order in events:
        write_order(
            bucket,
            order,
            {
                "messageId": message_id,
                "messageAttributes": {
                    "source": {"stringValue": "demo_lakehouse_dataset"},
                    "ingest_time": {"stringValue": ingest_iso},
                },
            },
        )
    print(f"[PASS] Seeded {len(events)} Bronze event(s) for {args.count} demo order(s) on {args.date}")

    for command in (
        [sys.executable, str(ROOT / "scripts" / "init_lakehouse_local.py")],
        [sys.executable, str(ROOT / "scripts" / "project_bronze_to_staging.py"), "--date", args.date],
        [sys.executable, str(ROOT / "scripts" / "run_lakehouse_local.py"), "--date", args.date, "--gold"],
    ):
        result = subprocess.run(command, cwd=ROOT)
        if result.returncode != 0:
            return result.returncode

    status_rows = execute_sql(
        f"SELECT status, is_terminal, delivery_attempt, count(*) "
        f"FROM iceberg.ghn_analytics.orders WHERE created_date = DATE '{args.date}' "
        f"GROUP BY status, is_terminal, delivery_attempt ORDER BY status, delivery_attempt"
    )
    print("\nSilver orders breakdown (status, is_terminal, attempt, count):")
    for row in status_rows:
        print(f"  {row}")

    gold_rows = execute_sql(
        "SELECT created_date, total_orders, delivered_orders, first_attempt_delivered, "
        "first_attempt_completed, returned_orders, failed_orders, mature_cohort_orders, "
        "avg_lead_time_hours, fadr_pct, return_rate_pct, total_cod_amount, total_shipping_fee "
        f"FROM iceberg.ghn_analytics.delivery_kpis WHERE created_date = DATE '{args.date}'"
    )
    print("\nGold delivery_kpis row:")
    for row in gold_rows:
        print(f"  {row}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

