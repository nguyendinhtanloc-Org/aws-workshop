#!/usr/bin/env python3
"""Create local Iceberg schemas and tables through Trino."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from shared.trino_client import execute_sql  # noqa: E402


def main() -> int:
    sql = (ROOT / "sql" / "06_create_local_lakehouse.sql").read_text(encoding="utf-8")
    statements = []
    for part in sql.split(";"):
        lines = [line for line in part.splitlines() if not line.strip().startswith("--")]
        statement = "\n".join(lines).strip()
        if statement:
            statements.append(statement)
    for statement in statements:
        execute_sql(statement)

    # Evolve existing local tables cleanly if created before newer columns were added.
    migrations = (
        (
            "iceberg.bronze_staging.normalized_orders",
            (
                ("shop_id", "varchar"),
                ("from_province_id", "integer"),
                ("service_type_id", "integer"),
                ("payment_type_id", "integer"),
            ),
        ),
        (
            "iceberg.ghn_analytics.delivery_kpis",
            (
                ("first_attempt_delivered", "integer"),
                ("first_attempt_completed", "integer"),
                ("mature_cohort_orders", "integer"),
                ("fadr_pct", "double"),
                ("return_rate_pct", "double"),
                ("total_shipping_fee", "decimal(14, 2)"),
            ),
        ),
        (
            "iceberg.ghn_analytics.order_events",
            (
                ("raw_uri", "varchar"),
            ),
        ),
        (
            "iceberg.ghn_analytics.orders",
            (
                ("is_redacted", "boolean"),
                ("redacted_at", "timestamp(6) with time zone"),
                ("shop_id", "varchar"),
                ("from_province_id", "integer"),
                ("service_type_id", "integer"),
                ("payment_type_id", "integer"),
                ("raw_uri", "varchar"),
            ),
        ),
    )
    for table_name, columns in migrations:
        existing = {row[0] for row in execute_sql(f"DESCRIBE {table_name}")}
        for col_name, col_type in columns:
            if col_name not in existing:
                execute_sql(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_type}")

    import os

    sys.path.insert(0, str(ROOT / "src" / "lambda" / "processor"))
    from bronze import prepare_table

    prepare_table(os.environ.get("MINIO_BRONZE_BUCKET", "warehouse"))

    print("[PASS] Local Iceberg schemas and tables initialized")
    for row in execute_sql("SHOW TABLES FROM iceberg.bronze_staging"):
        print(f"  bronze_staging.{row[0]}")
    for row in execute_sql("SHOW TABLES FROM iceberg.ghn_analytics"):
        print(f"  ghn_analytics.{row[0]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
