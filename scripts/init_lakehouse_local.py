#!/usr/bin/env python3
"""Create Iceberg tables in Trino or Athena according to APP_ENV."""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from shared.lakehouse import engine, execute_sql, load_settings  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    load_settings(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", choices=("local", "aws"), help="override APP_ENV")
    parser.add_argument("--bucket", help="lakehouse bucket (AWS: CuratedBucketName from CDK)")
    args = parser.parse_args(argv)
    if args.env:
        os.environ["APP_ENV"] = args.env
    aws = engine() == "athena"
    bucket = args.bucket or os.environ.get("LAKEHOUSE_BUCKET") or (None if aws else "warehouse")
    if not bucket or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        parser.error("provide a valid S3 bucket using --bucket or LAKEHOUSE_BUCKET")

    filename = "01_create_iceberg_tables.sql" if aws else "06_create_local_lakehouse.sql"
    sql = (ROOT / "sql" / filename).read_text(encoding="utf-8")
    sql = sql.replace("${LAKEHOUSE_BUCKET}", bucket)
    statements = []
    for part in sql.split(";"):
        lines = [line for line in part.splitlines() if not line.strip().startswith("--")]
        statement = "\n".join(lines).strip()
        if statement:
            statements.append(statement)
    for statement in statements:
        if aws and statement.startswith("CREATE DATABASE"):
            continue  # CDK owns the Glue databases.
        execute_sql(statement)

    if aws:
        # CREATE IF NOT EXISTS leaves existing tables in place. Check their
        # locations before the operator enables the scheduled workflows.
        import boto3
        from botocore.config import Config

        glue = boto3.client("glue", config=Config(ignore_configured_endpoint_urls=True))
        for statement in statements:
            match = re.search(r"CREATE TABLE IF NOT EXISTS (\w+)\.(\w+).*?LOCATION '([^']+)'", statement, re.S)
            if match:
                database, table_name, expected = match.groups()
                table = glue.get_table(DatabaseName=database, Name=table_name)["Table"]
                actual = table.get("StorageDescriptor", {}).get("Location", "")
                if actual.rstrip("/") != expected.rstrip("/"):
                    raise RuntimeError(f"{database}.{table_name} points to {actual!r}, expected {expected!r}")
        execute_sql((ROOT / "sql" / "05_create_masked_views.sql").read_text(encoding="utf-8"))
        print("[PASS] Athena Iceberg tables and masked view initialized")
        return 0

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
