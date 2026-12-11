#!/usr/bin/env python3
"""Run Silver and Gold Iceberg refreshes for a date using APP_ENV."""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from shared.lakehouse import engine, execute_sql, load_settings, render_sql  # noqa: E402


def _load_sql_file(filename: str, day: str | None = None) -> str:
    raw = (ROOT / "sql" / filename).read_text(encoding="utf-8")
    return render_sql(raw, "trino", day)


def silver_order_events(day: str) -> None:
    execute_sql(_load_sql_file("02_merge_order_events.sql", day))


def silver_orders(day: str) -> None:
    execute_sql(_load_sql_file("03_merge_orders.sql", day))


def gold_kpis(day: str) -> None:
    execute_sql(_load_sql_file("07_refresh_gold_kpis.sql", day))


def gold_shop_kpis(day: str | None = None) -> None:
    execute_sql(_load_sql_file("09_refresh_shop_daily_kpis.sql", day=day))


def gold_route_kpis(day: str | None = None) -> None:
    execute_sql(_load_sql_file("10_refresh_route_kpis.sql", day=day))


MAINTENANCE_TABLES = (
    "iceberg.ghn_analytics.order_events",
    "iceberg.ghn_analytics.orders",
    "iceberg.ghn_analytics.delivery_kpis",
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
    load_settings(ROOT / ".env")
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
    parser.add_argument("--env", choices=("local", "aws"), help="override APP_ENV")
    args = parser.parse_args()
    if args.env:
        os.environ["APP_ENV"] = args.env
    if args.maintain and engine() == "athena":
        parser.error("run the CDK maintenance workflow for Athena")

    if not args.date and not args.maintain:
        parser.error("provide --date <YYYY-MM-DD> and/or --maintain")

    if args.date:
        silver_order_events(args.date)
        silver_orders(args.date)
        print(f"[PASS] Silver refresh complete for {args.date}")
        if args.gold:
            gold_kpis(args.date)
            gold_shop_kpis(args.date)
            gold_route_kpis(args.date)
            print(f"[PASS] Gold refresh complete for {args.date}")

    if args.maintain:
        maintain_tables(args.retention)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
