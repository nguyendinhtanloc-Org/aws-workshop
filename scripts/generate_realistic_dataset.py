#!/usr/bin/env python3
"""Generate a realistic multi-shop, multi-route historical dataset into the local Lakehouse.

Models 8 Vietnamese e-commerce shops across North/Central/South Vietnam with:
- Category-specific return rates, COD amounts, weights, and service mix
- Weekend, payday (25th-28th), and double-day sale (10/10, 11/11, 12/12) spikes
- Distance-driven lead times (intra-city, intra-region, inter-region) creating realistic SLA patterns
- Fast batched staging load + idempotent Silver/Gold MERGE reuse of production SQL
"""
from __future__ import annotations

import argparse
import hashlib
import random
import sys
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import init_lakehouse_local  # noqa: E402
import run_lakehouse_local  # noqa: E402
import sync_dimensions  # noqa: E402

from shared.trino_client import execute_sql  # noqa: E402

SHOP_PROFILES: tuple[dict[str, Any], ...] = (
    {
        "shop_id": "SHOP-HCM-FASHION",
        "origin_province_id": 202,
        "volume_weight": 0.22,
        "flow_weights": (0.64, 0.14, 0.14, 0.06, 0.02),
        "cod_range": (220_000, 850_000),
        "weight_range": (300, 950),
        "service_weights": (0.20, 0.75, 0.05),
    },
    {
        "shop_id": "SHOP-HN-TECH",
        "origin_province_id": 201,
        "volume_weight": 0.15,
        "flow_weights": (0.80, 0.09, 0.04, 0.05, 0.02),
        "cod_range": (1_200_000, 4_500_000),
        "weight_range": (800, 3_500),
        "service_weights": (0.35, 0.55, 0.10),
    },
    {
        "shop_id": "SHOP-HCM-BEAUTY",
        "origin_province_id": 202,
        "volume_weight": 0.16,
        "flow_weights": (0.76, 0.11, 0.06, 0.05, 0.02),
        "cod_range": (180_000, 720_000),
        "weight_range": (150, 600),
        "service_weights": (0.35, 0.63, 0.02),
    },
    {
        "shop_id": "SHOP-DN-HOME",
        "origin_province_id": 203,
        "volume_weight": 0.10,
        "flow_weights": (0.70, 0.14, 0.09, 0.05, 0.02),
        "cod_range": (350_000, 1_800_000),
        "weight_range": (1_500, 6_000),
        "service_weights": (0.05, 0.55, 0.40),
    },
    {
        "shop_id": "SHOP-BD-SPORTS",
        "origin_province_id": 205,
        "volume_weight": 0.09,
        "flow_weights": (0.73, 0.12, 0.08, 0.05, 0.02),
        "cod_range": (280_000, 1_200_000),
        "weight_range": (500, 2_500),
        "service_weights": (0.15, 0.70, 0.15),
    },
    {
        "shop_id": "SHOP-HN-BOOKS",
        "origin_province_id": 201,
        "volume_weight": 0.08,
        "flow_weights": (0.83, 0.08, 0.03, 0.04, 0.02),
        "cod_range": (80_000, 350_000),
        "weight_range": (250, 1_200),
        "service_weights": (0.10, 0.85, 0.05),
    },
    {
        "shop_id": "SHOP-CT-FOOD",
        "origin_province_id": 220,
        "volume_weight": 0.08,
        "flow_weights": (0.75, 0.11, 0.07, 0.05, 0.02),
        "cod_range": (150_000, 600_000),
        "weight_range": (400, 2_000),
        "service_weights": (0.25, 0.65, 0.10),
    },
    {
        "shop_id": "SHOP-HCM-BABY",
        "origin_province_id": 202,
        "volume_weight": 0.12,
        "flow_weights": (0.78, 0.10, 0.05, 0.05, 0.02),
        "cod_range": (250_000, 1_100_000),
        "weight_range": (400, 2_200),
        "service_weights": (0.25, 0.65, 0.10),
    },
)

FLOWS = ("happy_path", "retry_delivery", "return_to_sender", "cancelled_early", "in_progress")
SERVICE_IDS = (1, 2, 5)

DEST_PROVINCES: tuple[tuple[int, float], ...] = (
    (202, 0.30),  # Ho Chi Minh
    (201, 0.24),  # Ha Noi
    (203, 0.10),  # Da Nang
    (205, 0.08),  # Binh Duong
    (204, 0.07),  # Dong Nai
    (220, 0.06),  # Can Tho
    (224, 0.05),  # Hai Phong
    (208, 0.03),  # Khanh Hoa
    (206, 0.02),  # Ba Ria - Vung Tau
    (209, 0.02),  # Lam Dong
    (207, 0.015),  # Gia Lai
    (210, 0.015),  # Dak Lak
)

PROVINCE_REGION: dict[int, str] = {
    int(p["province_id"]): str(p["region"]) for p in sync_dimensions.DEFAULT_PROVINCES
}

STAGING_COLUMNS = (
    "event_id",
    "order_code",
    "client_order_code",
    "shop_id",
    "status",
    "event_type",
    "source",
    "created_at",
    "updated_at",
    "delivered_at",
    "created_date",
    "delivery_attempt",
    "phase_rank",
    "weight",
    "shipping_fee",
    "cod_amount",
    "lead_time_hours",
    "to_name",
    "to_phone",
    "to_address",
    "from_province_id",
    "to_province_id",
    "to_district_id",
    "service_type_id",
    "payment_type_id",
    "raw_uri",
    "raw_sha256",
    "ingest_time",
)


def _q(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float | Decimal):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def day_volume_multiplier(day: date) -> float:
    """Return realistic e-commerce volume multiplier (double-day sales, weekends, payday)."""
    mult = 1.0
    if day.month == day.day and day.month in (9, 10, 11, 12):
        mult *= 2.25
    elif day.weekday() in (5, 6):
        mult *= 1.25
    if 25 <= day.day <= 28:
        mult *= 1.15
    return mult


def _sample_lead_time_hours(
    rng: random.Random,
    *,
    from_province_id: int,
    to_province_id: int,
    service_type_id: int,
    retry: bool,
) -> float:
    same_province = from_province_id == to_province_id
    same_region = PROVINCE_REGION.get(from_province_id) == PROVINCE_REGION.get(to_province_id)

    if same_province:
        low, high = (3.5, 11.5) if service_type_id == 1 else (5.0, 22.0)
    elif same_region:
        low, high = (7.0, 16.5) if service_type_id == 1 else (11.0, 29.0)
    else:
        if service_type_id == 1:
            low, high = (22.0, 56.0)
        elif service_type_id == 5:
            low, high = (48.0, 108.0)
        else:
            low, high = (34.0, 86.0)

    hours = rng.uniform(low, high)
    if retry:
        hours += rng.uniform(14.0, 28.0)
    return round(hours, 2)


def _shipping_fee(
    *,
    from_province_id: int,
    to_province_id: int,
    service_type_id: int,
    weight_g: int,
) -> int:
    base = 18_000 if from_province_id == to_province_id else (
        26_000
        if PROVINCE_REGION.get(from_province_id) == PROVINCE_REGION.get(to_province_id)
        else 38_000
    )
    if service_type_id == 1:
        base += 14_000
    elif service_type_id == 5:
        base += 20_000
    extra_weight = max(0, (weight_g - 500) // 500) * 4_000
    return base + extra_weight


def generate_day_staging_rows(
    day: date,
    *,
    base_orders: int,
    rng: random.Random,
    is_recent_day: bool = False,
) -> tuple[int, list[dict[str, Any]]]:
    """Generate deterministic staging event rows for one calendar day."""
    order_count = max(1, int(round(base_orders * day_volume_multiplier(day))))
    shop_weights = [float(s["volume_weight"]) for s in SHOP_PROFILES]
    dest_ids = [d[0] for d in DEST_PROVINCES]
    dest_weights = [d[1] for d in DEST_PROVINCES]

    day_str = day.isoformat()
    day_compact = day_str.replace("-", "")
    day_start = datetime(day.year, day.month, day.day, 0, 0, 0, tzinfo=UTC)

    rows: list[dict[str, Any]] = []
    for idx in range(1, order_count + 1):
        shop = rng.choices(SHOP_PROFILES, weights=shop_weights, k=1)[0]
        from_prov = int(shop["origin_province_id"])
        to_prov = rng.choices(dest_ids, weights=dest_weights, k=1)[0]
        service_id = rng.choices(SERVICE_IDS, weights=shop["service_weights"], k=1)[0]
        payment_id = 1 if rng.random() < 0.35 else 2

        flow_weights = list(shop["flow_weights"])
        if not is_recent_day:
            # Older days have matured; shift in_progress weight into happy_path.
            flow_weights[0] += flow_weights[4]
            flow_weights[4] = 0.0
        flow = rng.choices(FLOWS, weights=flow_weights, k=1)[0]

        order_code = f"HIST-{day_compact}-{idx:05d}"
        created_at = day_start + timedelta(minutes=rng.randint(0, 1435))
        weight = rng.randint(*shop["weight_range"])
        shipping_fee = _shipping_fee(
            from_province_id=from_prov,
            to_province_id=to_prov,
            service_type_id=service_id,
            weight_g=weight,
        )
        cod_amount = 0 if flow == "cancelled_early" else (
            0 if rng.random() < 0.15 else rng.randrange(shop["cod_range"][0], shop["cod_range"][1], 10_000)
        )
        to_district = 1440 + (to_prov % 20) * 10 + (idx % 6)
        phone = f"09{rng.randint(10_000_000, 99_999_999):08d}"

        base_row: dict[str, Any] = {
            "order_code": order_code,
            "client_order_code": f"CL-{order_code}",
            "shop_id": str(shop["shop_id"]),
            "source": "historical_backfill",
            "created_at": created_at.isoformat(),
            "created_date": day_str,
            "weight": Decimal(weight),
            "shipping_fee": Decimal(shipping_fee),
            "cod_amount": Decimal(cod_amount),
            "to_name": f"Khach hang {idx:05d}",
            "to_phone": phone,
            "to_address": f"So {(idx % 250) + 1} Duong Mau, Tinh {to_prov}",
            "from_province_id": from_prov,
            "to_province_id": to_prov,
            "to_district_id": to_district,
            "service_type_id": service_id,
            "payment_type_id": payment_id,
        }

        def _append_event(
            step_tag: str,
            status: str,
            event_type: str,
            updated_dt: datetime,
            attempt: int,
            phase: int,
            delivered_dt: datetime | None = None,
            lead_hours: float | None = None,
            *,
            _order_code: str = order_code,
            _base_row: dict[str, Any] = base_row,
        ) -> None:
            raw_uri = f"s3://warehouse/bronze_staging/raw/backfill/{day_str}/{_order_code}_{step_tag}.json"
            digest = hashlib.sha256(f"{_order_code}:{step_tag}:{status}".encode()).hexdigest()
            rows.append(
                {
                    **_base_row,
                    "event_id": digest[:32],
                    "status": status,
                    "event_type": event_type,
                    "updated_at": updated_dt.isoformat(),
                    "delivered_at": delivered_dt.isoformat() if delivered_dt else None,
                    "delivery_attempt": attempt,
                    "phase_rank": phase,
                    "lead_time_hours": Decimal(str(lead_hours)) if lead_hours is not None else None,
                    "raw_uri": raw_uri,
                    "raw_sha256": digest,
                    "ingest_time": (updated_dt + timedelta(seconds=5)).isoformat(),
                }
            )

        _append_event("01_create", "ready_to_pick", "create", created_at, 1, 10)

        if flow == "happy_path":
            lead_h = _sample_lead_time_hours(
                rng,
                from_province_id=from_prov,
                to_province_id=to_prov,
                service_type_id=service_id,
                retry=False,
            )
            deliv_dt = created_at + timedelta(hours=lead_h)
            _append_event("02_delivered", "delivered", "switch_status", deliv_dt, 1, 100, deliv_dt, lead_h)
        elif flow == "retry_delivery":
            lead_h = _sample_lead_time_hours(
                rng,
                from_province_id=from_prov,
                to_province_id=to_prov,
                service_type_id=service_id,
                retry=True,
            )
            fail_dt = created_at + timedelta(hours=max(3.0, lead_h * 0.45))
            deliv_dt = created_at + timedelta(hours=lead_h)
            _append_event("02_fail", "delivery_fail", "switch_status", fail_dt, 1, 50)
            _append_event("03_delivered", "delivered", "switch_status", deliv_dt, 2, 100, deliv_dt, lead_h)
        elif flow == "return_to_sender":
            fail_dt = created_at + timedelta(hours=rng.uniform(8.0, 30.0))
            ret_dt = fail_dt + timedelta(hours=rng.uniform(24.0, 72.0))
            _append_event("02_fail", "delivery_fail", "switch_status", fail_dt, 1, 50)
            _append_event("03_returned", "returned", "switch_status", ret_dt, 2, 100)
        elif flow == "cancelled_early":
            cancel_dt = created_at + timedelta(minutes=rng.randint(15, 180))
            _append_event("02_cancel", "cancel", "switch_status", cancel_dt, 1, 100)
        else:
            transit_dt = created_at + timedelta(hours=rng.uniform(2.0, 10.0))
            _append_event("02_delivering", "delivering", "switch_status", transit_dt, 1, 40)

    return order_count, rows


def _row_to_sql_tuple(row: dict[str, Any]) -> str:
    vals = [
        _q(row["event_id"]),
        _q(row["order_code"]),
        _q(row["client_order_code"]),
        _q(row["shop_id"]),
        _q(row["status"]),
        _q(row["event_type"]),
        _q(row["source"]),
        f"from_iso8601_timestamp({_q(row['created_at'])})",
        f"from_iso8601_timestamp({_q(row['updated_at'])})",
        f"from_iso8601_timestamp({_q(row['delivered_at'])})" if row["delivered_at"] else "NULL",
        f"DATE {_q(row['created_date'])}",
        _q(row["delivery_attempt"]),
        _q(row["phase_rank"]),
        _q(row["weight"]),
        _q(row["shipping_fee"]),
        _q(row["cod_amount"]),
        _q(row["lead_time_hours"]),
        _q(row["to_name"]),
        _q(row["to_phone"]),
        _q(row["to_address"]),
        _q(row["from_province_id"]),
        _q(row["to_province_id"]),
        _q(row["to_district_id"]),
        _q(row["service_type_id"]),
        _q(row["payment_type_id"]),
        _q(row["raw_uri"]),
        _q(row["raw_sha256"]),
        f"from_iso8601_timestamp({_q(row['ingest_time'])})",
    ]
    return f"({', '.join(vals)})"


def _run_sql_file(filename: str) -> None:
    sql = run_lakehouse_local._load_sql_file(filename, day=None)
    execute_sql(sql)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=60, help="Number of historical days (default: 60)")
    parser.add_argument(
        "--orders-per-day",
        type=int,
        default=200,
        help="Baseline orders per day before seasonality (default: 200)",
    )
    parser.add_argument(
        "--end-date",
        default="2026-11-29",
        help="Last historical date YYYY-MM-DD (default: 2026-11-29 so demo/chaos dates stay separate)",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed (default: 42)")
    parser.add_argument("--batch-size", type=int, default=250, help="Rows per Trino INSERT batch")
    parser.add_argument("--dry-run", action="store_true", help="Compute volumes without writing to Trino")
    parser.add_argument(
        "--maintain",
        action="store_true",
        help="Run Iceberg OPTIMIZE + expire_snapshots after backfill",
    )
    args = parser.parse_args()

    end_day = date.fromisoformat(args.end_date)
    start_day = end_day - timedelta(days=args.days - 1)
    rng = random.Random(args.seed)

    total_orders = 0
    all_rows: list[dict[str, Any]] = []
    for offset in range(args.days):
        cur_day = start_day + timedelta(days=offset)
        is_recent = offset >= args.days - 2
        day_orders, day_rows = generate_day_staging_rows(
            cur_day,
            base_orders=args.orders_per_day,
            rng=rng,
            is_recent_day=is_recent,
        )
        total_orders += day_orders
        all_rows.extend(day_rows)

    print(
        f"[INFO] Generated {total_orders:,} orders ({len(all_rows):,} events) "
        f"across {args.days} days ({start_day} .. {end_day}, seed={args.seed})"
    )
    if args.dry_run:
        return 0

    t0 = time.monotonic()
    init_lakehouse_local.main()
    sync_dimensions.sync_all(target="local", live_ghn=False)

    # Idempotent reload of the backfill window without touching webhook/demo rows.
    execute_sql(
        "DELETE FROM iceberg.bronze_staging.normalized_orders "
        f"WHERE source = 'historical_backfill' "
        f"AND created_date BETWEEN DATE '{start_day}' AND DATE '{end_day}'"
    )

    col_list = ", ".join(STAGING_COLUMNS)
    batches = 0
    for start in range(0, len(all_rows), args.batch_size):
        chunk = all_rows[start : start + args.batch_size]
        values_sql = ",\n".join(_row_to_sql_tuple(r) for r in chunk)
        execute_sql(f"INSERT INTO iceberg.bronze_staging.normalized_orders ({col_list}) VALUES {values_sql}")
        batches += 1

    print(f"[PASS] Loaded {len(all_rows):,} staging events in {batches} batch(es) ({time.monotonic() - t0:.1f}s)")

    # Run atomic production Silver & Gold MERGEs across the full dataset.
    for filename, label in (
        ("02_merge_order_events.sql", "Silver order_events"),
        ("03_merge_orders.sql", "Silver orders"),
        ("07_refresh_gold_kpis.sql", "Gold delivery_kpis"),
        ("09_refresh_shop_daily_kpis.sql", "Gold shop_daily_kpis"),
        ("10_refresh_route_kpis.sql", "Gold route_kpis"),
    ):
        step_t0 = time.monotonic()
        _run_sql_file(filename)
        print(f"[PASS] Refreshed {label} ({time.monotonic() - step_t0:.1f}s)")

    if args.maintain:
        run_lakehouse_local.maintain_tables("7d")

    print(f"[DONE] Historical backfill complete in {time.monotonic() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

