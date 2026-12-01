#!/usr/bin/env python3
"""Run local Silver and Gold Iceberg refreshes for a date."""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from shared.trino_client import execute_sql  # noqa: E402

# Matches TERMINAL_STATUSES in src/lambda/processor/transformer.py and watchlist.is_terminal.
# Retryable states (`delivery_fail` / `failed`, `return_fail`, `returning`, etc.) are NOT terminal.
TERMINAL_STATUS_SQL = (
    "status IN ("
    "'delivered','returned','cancel','cancelled',"
    "'exception','lost','damage','scrap')"
)


def _validate_day(day: str) -> str:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        raise ValueError(f"invalid ISO date {day!r}; expected YYYY-MM-DD")
    return day


def silver_order_events(day: str) -> None:
    day = _validate_day(day)
    execute_sql(f"""
MERGE INTO iceberg.ghn_analytics.order_events t
USING (
    SELECT order_code, status, updated_at, created_date,
           min(event_id) AS event_id,
           max(delivery_attempt) AS delivery_attempt,
           max(phase_rank) AS phase_rank
    FROM iceberg.bronze_staging.normalized_orders
    WHERE created_date = DATE '{day}'
    GROUP BY order_code, status, updated_at, created_date
) s
ON t.order_code = s.order_code AND t.status = s.status
   AND t.updated_at = s.updated_at AND t.created_date = s.created_date
WHEN NOT MATCHED THEN
    INSERT (order_code, status, updated_at, created_date, event_id, delivery_attempt, phase_rank, ingested_at)
    VALUES (s.order_code, s.status, s.updated_at, s.created_date, s.event_id, s.delivery_attempt, s.phase_rank, current_timestamp)
""")


def silver_orders(day: str) -> None:
    day = _validate_day(day)
    execute_sql(f"""
MERGE INTO iceberg.ghn_analytics.orders t
USING (
    SELECT *
    FROM (
        SELECT enriched.*,
               row_number() OVER (
                   PARTITION BY order_code, created_date
                   ORDER BY is_terminal DESC, delivery_attempt DESC, phase_rank DESC, updated_at DESC
               ) AS rn
        FROM (
            SELECT n.*, ({TERMINAL_STATUS_SQL}) AS is_terminal
            FROM iceberg.bronze_staging.normalized_orders n
            WHERE n.created_date = DATE '{day}'
        ) enriched
    ) ranked
    WHERE rn = 1
) s
ON t.order_code = s.order_code AND t.created_date = s.created_date
WHEN MATCHED AND (
    NOT t.is_terminal AND (
        s.is_terminal
        OR s.delivery_attempt > t.delivery_attempt
        OR (s.delivery_attempt = t.delivery_attempt AND (
            s.phase_rank > t.phase_rank
            OR (s.phase_rank = t.phase_rank AND s.updated_at > t.updated_at)))
    )
) THEN
    UPDATE SET
        status = s.status, is_terminal = s.is_terminal, delivery_attempt = s.delivery_attempt,
        phase_rank = s.phase_rank, updated_at = s.updated_at,
        delivered_at = COALESCE(s.delivered_at, t.delivered_at),
        weight = COALESCE(s.weight, t.weight), shipping_fee = COALESCE(s.shipping_fee, t.shipping_fee),
        cod_amount = COALESCE(s.cod_amount, t.cod_amount), lead_time_hours = COALESCE(s.lead_time_hours, t.lead_time_hours),
        to_name = COALESCE(s.to_name, t.to_name), to_phone = COALESCE(s.to_phone, t.to_phone),
        to_address = COALESCE(s.to_address, t.to_address),
        to_province_id = COALESCE(s.to_province_id, t.to_province_id),
        to_district_id = COALESCE(s.to_district_id, t.to_district_id),
        ingested_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (order_code, client_order_code, status, is_terminal, delivery_attempt, phase_rank,
            created_at, created_date, updated_at, delivered_at, weight, shipping_fee,
            cod_amount, lead_time_hours, to_name, to_phone, to_address, to_province_id,
            to_district_id, ingested_at)
    VALUES (s.order_code, s.client_order_code, s.status, s.is_terminal, s.delivery_attempt,
            s.phase_rank, s.created_at, s.created_date, s.updated_at, s.delivered_at, s.weight,
            s.shipping_fee, s.cod_amount, s.lead_time_hours, s.to_name, s.to_phone, s.to_address,
            s.to_province_id, s.to_district_id, current_timestamp)
""")


def gold_kpis(day: str) -> None:
    day = _validate_day(day)
    execute_sql(f"DELETE FROM iceberg.ghn_analytics.delivery_kpis WHERE created_date = DATE '{day}'")
    execute_sql(f"""
INSERT INTO iceberg.ghn_analytics.delivery_kpis
SELECT
    created_date,
    count(*) AS total_orders,
    count_if(status = 'delivered') AS delivered_orders,
    count_if(status = 'returned') AS returned_orders,
    count_if(status IN ('delivery_fail','failed','exception','lost','damage','scrap','return_fail')) AS failed_orders,
    avg(CAST(lead_time_hours AS DOUBLE)) AS avg_lead_time_hours,
    sum(cod_amount) AS total_cod_amount,
    current_timestamp AS aggregated_at
FROM iceberg.ghn_analytics.orders
WHERE created_date = DATE '{day}'
GROUP BY created_date
""")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, help="created_date to refresh, e.g. 2026-12-01")
    parser.add_argument("--gold", action="store_true", help="also refresh delivery KPIs")
    args = parser.parse_args()

    silver_order_events(args.date)
    silver_orders(args.date)
    print(f"[PASS] Silver refresh complete for {args.date}")
    if args.gold:
        gold_kpis(args.date)
        print(f"[PASS] Gold refresh complete for {args.date}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
