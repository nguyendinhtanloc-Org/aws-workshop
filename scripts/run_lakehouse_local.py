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
           max(phase_rank) AS phase_rank,
           min(raw_uri) AS raw_uri
    FROM iceberg.bronze_staging.normalized_orders
    WHERE created_date = DATE '{day}'
    GROUP BY order_code, status, updated_at, created_date
) s
ON t.order_code = s.order_code AND t.status = s.status
   AND t.updated_at = s.updated_at AND t.created_date = s.created_date
WHEN NOT MATCHED THEN
    INSERT (order_code, status, updated_at, created_date, event_id, delivery_attempt, phase_rank, ingested_at, raw_uri)
    VALUES (s.order_code, s.status, s.updated_at, s.created_date, s.event_id, s.delivery_attempt, s.phase_rank, current_timestamp, s.raw_uri)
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
                   ORDER BY
                       is_terminal DESC,
                       CASE WHEN is_terminal THEN ingest_time END ASC NULLS LAST,
                       delivery_attempt DESC,
                       phase_rank DESC,
                       updated_at DESC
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
    NOT COALESCE(t.is_redacted, false) AND NOT t.is_terminal AND (
        s.is_terminal
        OR s.delivery_attempt > t.delivery_attempt
        OR (s.delivery_attempt = t.delivery_attempt AND (
            s.phase_rank > t.phase_rank
            OR (s.phase_rank = t.phase_rank AND s.updated_at > t.updated_at)))
    )
) THEN
    UPDATE SET
        shop_id = COALESCE(s.shop_id, t.shop_id),
        status = s.status, is_terminal = s.is_terminal, delivery_attempt = s.delivery_attempt,
        phase_rank = s.phase_rank, updated_at = s.updated_at,
        delivered_at = COALESCE(s.delivered_at, t.delivered_at),
        weight = COALESCE(s.weight, t.weight), shipping_fee = COALESCE(s.shipping_fee, t.shipping_fee),
        cod_amount = COALESCE(s.cod_amount, t.cod_amount), lead_time_hours = COALESCE(s.lead_time_hours, t.lead_time_hours),
        to_name = CASE WHEN t.is_redacted THEN t.to_name ELSE COALESCE(s.to_name, t.to_name) END,
        to_phone = CASE WHEN t.is_redacted THEN t.to_phone ELSE COALESCE(s.to_phone, t.to_phone) END,
        to_address = CASE WHEN t.is_redacted THEN t.to_address ELSE COALESCE(s.to_address, t.to_address) END,
        from_province_id = COALESCE(s.from_province_id, t.from_province_id),
        to_province_id = COALESCE(s.to_province_id, t.to_province_id),
        to_district_id = COALESCE(s.to_district_id, t.to_district_id),
        service_type_id = COALESCE(s.service_type_id, t.service_type_id),
        payment_type_id = COALESCE(s.payment_type_id, t.payment_type_id),
        ingested_at = current_timestamp,
        raw_uri = COALESCE(s.raw_uri, t.raw_uri)
WHEN NOT MATCHED THEN
    INSERT (order_code, client_order_code, shop_id, status, is_terminal, delivery_attempt, phase_rank,
            created_at, created_date, updated_at, delivered_at, weight, shipping_fee,
            cod_amount, lead_time_hours, to_name, to_phone, to_address, from_province_id,
            to_province_id, to_district_id, service_type_id, payment_type_id,
            is_redacted, redacted_at, ingested_at, raw_uri)
    VALUES (s.order_code, s.client_order_code, s.shop_id, s.status, s.is_terminal, s.delivery_attempt,
            s.phase_rank, s.created_at, s.created_date, s.updated_at, s.delivered_at, s.weight,
            s.shipping_fee, s.cod_amount, s.lead_time_hours, s.to_name, s.to_phone, s.to_address,
            s.from_province_id, s.to_province_id, s.to_district_id, s.service_type_id, s.payment_type_id,
            false, NULL, current_timestamp, s.raw_uri)
""")


def gold_kpis(day: str) -> None:
    day = _validate_day(day)
    execute_sql(f"""
MERGE INTO iceberg.ghn_analytics.delivery_kpis t
USING (
    WITH daily_counts AS (
        SELECT
            created_date,
            CAST(count(*) AS INTEGER) AS total_orders,
            CAST(count_if(status = 'delivered') AS INTEGER) AS delivered_orders,
            CAST(count_if(status = 'delivered' AND delivery_attempt = 1) AS INTEGER) AS first_attempt_delivered,
            CAST(
                count_if(
                    status = 'delivered'
                    OR delivery_attempt > 1
                    OR status IN (
                        'delivery_fail', 'failed', 'returned',
                        'waiting_to_return', 'return', 'return_transporting',
                        'return_sorting', 'returning', 'return_fail'
                    )
                ) AS INTEGER
            ) AS first_attempt_completed,
            CAST(count_if(status = 'returned') AS INTEGER) AS returned_orders,
            CAST(
                count_if(
                    status IN (
                        'delivery_fail', 'failed', 'exception',
                        'lost', 'damage', 'scrap', 'return_fail'
                    )
                ) AS INTEGER
            ) AS failed_orders,
            CAST(count_if(is_terminal) AS INTEGER) AS mature_cohort_orders,
            avg(CAST(lead_time_hours AS DOUBLE)) AS avg_lead_time_hours,
            COALESCE(sum(cod_amount), DECIMAL '0.00') AS total_cod_amount,
            COALESCE(sum(shipping_fee), DECIMAL '0.00') AS total_shipping_fee
        FROM iceberg.ghn_analytics.orders
        WHERE created_date = DATE '{day}'
        GROUP BY created_date
    )
    SELECT
        created_date,
        total_orders,
        delivered_orders,
        first_attempt_delivered,
        first_attempt_completed,
        returned_orders,
        failed_orders,
        mature_cohort_orders,
        avg_lead_time_hours,
        round(
            100.0 * CAST(first_attempt_delivered AS DOUBLE)
            / NULLIF(CAST(first_attempt_completed AS DOUBLE), 0.0),
            2
        ) AS fadr_pct,
        round(
            100.0 * CAST(returned_orders AS DOUBLE)
            / NULLIF(CAST(mature_cohort_orders AS DOUBLE), 0.0),
            2
        ) AS return_rate_pct,
        total_cod_amount,
        total_shipping_fee,
        current_timestamp AS aggregated_at
    FROM daily_counts
) s
ON t.created_date = s.created_date
WHEN MATCHED THEN
    UPDATE SET
        total_orders = s.total_orders,
        delivered_orders = s.delivered_orders,
        first_attempt_delivered = s.first_attempt_delivered,
        first_attempt_completed = s.first_attempt_completed,
        returned_orders = s.returned_orders,
        failed_orders = s.failed_orders,
        mature_cohort_orders = s.mature_cohort_orders,
        avg_lead_time_hours = s.avg_lead_time_hours,
        fadr_pct = s.fadr_pct,
        return_rate_pct = s.return_rate_pct,
        total_cod_amount = s.total_cod_amount,
        total_shipping_fee = s.total_shipping_fee,
        aggregated_at = s.aggregated_at
WHEN NOT MATCHED THEN
    INSERT (
        created_date, total_orders, delivered_orders, first_attempt_delivered,
        first_attempt_completed, returned_orders, failed_orders, mature_cohort_orders,
        avg_lead_time_hours, fadr_pct, return_rate_pct, total_cod_amount,
        total_shipping_fee, aggregated_at
    )
    VALUES (
        s.created_date, s.total_orders, s.delivered_orders, s.first_attempt_delivered,
        s.first_attempt_completed, s.returned_orders, s.failed_orders, s.mature_cohort_orders,
        s.avg_lead_time_hours, s.fadr_pct, s.return_rate_pct, s.total_cod_amount,
        s.total_shipping_fee, s.aggregated_at
    )
""")


def _load_sql_file(filename: str, day: str | None = None) -> str:
    raw = (ROOT / "sql" / filename).read_text(encoding="utf-8")
    lines = [line for line in raw.splitlines() if not line.strip().startswith("--")]
    sql = "\n".join(lines).strip().rstrip(";")
    if day is not None:
        day = _validate_day(day)
        sql = sql.replace("WHERE 1 = 1", f"WHERE o.created_date = DATE '{day}'", 1)
    return sql


def gold_shop_kpis(day: str | None = None) -> None:
    execute_sql(_load_sql_file("09_refresh_shop_daily_kpis.sql", day=day))


def gold_route_kpis(day: str | None = None) -> None:
    execute_sql(_load_sql_file("10_refresh_route_kpis.sql", day=day))


def prune_staging(days: int = 7) -> None:
    """Prune bronze_staging rows older than `days` (Raw S3 & Silver retain full history)."""
    if days < 1:
        raise ValueError(f"staging retention days must be >= 1, got {days}")
    execute_sql(
        "DELETE FROM iceberg.bronze_staging.normalized_orders "
        f"WHERE ingest_time < current_timestamp - INTERVAL '{days}' DAY"
    )
    print(f"[PASS] Pruned iceberg.bronze_staging.normalized_orders older than {days}d")


def prune_quarantine(days: int = 30) -> None:
    """Prune bronze_staging.quarantine_records older than `days` (Raw S3 retains 365d)."""
    if days < 1:
        raise ValueError(f"quarantine retention days must be >= 1, got {days}")
    execute_sql(
        "DELETE FROM iceberg.bronze_staging.quarantine_records "
        f"WHERE ingest_time < current_timestamp - INTERVAL '{days}' DAY"
    )
    print(f"[PASS] Pruned iceberg.bronze_staging.quarantine_records older than {days}d")


MAINTENANCE_TABLES = (
    "iceberg.bronze_staging.normalized_orders",
    "iceberg.bronze_staging.quarantine_records",
    "iceberg.ghn_analytics.order_events",
    "iceberg.ghn_analytics.orders",
    "iceberg.ghn_analytics.delivery_kpis",
    "iceberg.ghn_analytics.shop_daily_kpis",
    "iceberg.ghn_analytics.route_kpis",
)


def _validate_retention(retention: str) -> str:
    if not re.fullmatch(r"\d+[dhms]", retention):
        raise ValueError(f"invalid retention threshold {retention!r}; expected e.g. '7d'")
    return retention


def _table_stats(table: str) -> tuple[int, int]:
    schema, name = table.rsplit(".", 1)
    files = int(execute_sql(f'SELECT count(*) FROM {schema}."{name}$files"')[0][0])
    snapshots = int(execute_sql(f'SELECT count(*) FROM {schema}."{name}$snapshots"')[0][0])
    return files, snapshots


def maintain_tables(retention: str = "7d") -> dict[str, dict[str, int]]:
    """Run Iceberg bin-pack compaction (OPTIMIZE) and snapshot expiration."""
    retention = _validate_retention(retention)
    report: dict[str, dict[str, int]] = {}
    for table in MAINTENANCE_TABLES:
        files_before, snaps_before = _table_stats(table)
        execute_sql(f"ALTER TABLE {table} EXECUTE optimize")
        execute_sql(
            f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention}')"
        )
        files_after, snaps_after = _table_stats(table)
        report[table] = {
            "files_before": files_before,
            "files_after": files_after,
            "snapshots_before": snaps_before,
            "snapshots_after": snaps_after,
        }
        print(
            f"[PASS] Maintained {table}: "
            f"files {files_before} -> {files_after}, "
            f"snapshots {snaps_before} -> {snaps_after} (retention={retention})"
        )
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", help="created_date to refresh, e.g. 2026-12-01")
    parser.add_argument("--gold", action="store_true", help="also refresh delivery KPIs")
    parser.add_argument(
        "--maintain",
        action="store_true",
        help="run Iceberg OPTIMIZE and expire_snapshots on Silver/Gold tables",
    )
    parser.add_argument(
        "--retention",
        default="7d",
        help="snapshot retention threshold for expire_snapshots (default: 7d)",
    )
    parser.add_argument(
        "--prune-staging-days",
        type=int,
        default=None,
        help="optional: delete bronze_staging rows older than N days (e.g. 7)",
    )
    parser.add_argument(
        "--prune-quarantine-days",
        type=int,
        default=None,
        help="optional: delete bronze_staging.quarantine_records rows older than N days (e.g. 30)",
    )
    args = parser.parse_args()

    if not args.date and not args.maintain and args.prune_staging_days is None and args.prune_quarantine_days is None:
        parser.error("provide --date <YYYY-MM-DD>, --maintain, --prune-staging-days, and/or --prune-quarantine-days")

    if args.date:
        silver_order_events(args.date)
        silver_orders(args.date)
        print(f"[PASS] Silver refresh complete for {args.date}")
        if args.gold:
            gold_kpis(args.date)
            gold_shop_kpis(args.date)
            gold_route_kpis(args.date)
            print(f"[PASS] Gold refresh complete for {args.date}")

    if args.prune_staging_days is not None:
        prune_staging(args.prune_staging_days)

    if args.prune_quarantine_days is not None:
        prune_quarantine(args.prune_quarantine_days)

    if args.maintain:
        maintain_tables(args.retention)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
