#!/usr/bin/env python3
"""Redact recipient PII in DynamoDB and Iceberg without deleting the order.

The command is intentionally dry-run by default. Use ``--apply`` only after a
legitimate deletion request has been approved. The redaction marker and
``is_redacted`` fence prevent later webhook/reconciliation events from
restoring PII through the state-machine or Iceberg MERGE paths.

Environment:
    ORDERS_TABLE_NAME: DynamoDB serving table (default: ghn-analytics-dev-orders)
    TRINO_ENDPOINT: local Trino endpoint (default: http://localhost:8080)
    ICEBERG_ORDERS_TABLE: fully-qualified Trino table (default:
        iceberg.ghn_analytics.orders)
"""
from __future__ import annotations

import argparse
import contextlib
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if os.path.join(ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(ROOT, "src"))

with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(Path(ROOT) / ".env")

from shared.trino_client import execute_sql  # noqa: E402

REDACTED = "REDACTED"


def sql_literal(value: str) -> str:
    """Return a safely escaped SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def table_name(value: str) -> str:
    """Allow only a qualified SQL identifier supplied by deployment config."""
    parts = value.split(".")
    if not parts or any(not part.replace("_", "").isalnum() for part in parts):
        raise ValueError(f"invalid Iceberg table name: {value!r}")
    return value


def find_order(table: Any, order_code: str, created_date: str | None) -> list[dict[str, Any]]:
    from boto3.dynamodb.conditions import Key

    response = table.query(
        KeyConditionExpression=Key("pk").eq(f"ORDER#{order_code}"),
        ConsistentRead=True,
    )
    items = list(response.get("Items", []))
    if created_date:
        items = [item for item in items if item.get("sk") == created_date]
    return items


def redact_ddb(table: Any, item: dict[str, Any], now: str) -> str:
    """Redact one item; repeated runs are safe and reported as already redacted."""
    from botocore.exceptions import ClientError

    if item.get("is_redacted") is True or item.get("to_phone") == REDACTED:
        return "already-redacted"
    try:
        table.update_item(
            Key={"pk": item["pk"], "sk": item["sk"]},
            UpdateExpression=(
                "SET to_name=:redacted, to_phone=:redacted, to_address=:redacted, "
                "is_redacted=:true, redacted_at=:at"
            ),
            ConditionExpression=(
                "attribute_exists(pk) AND "
                "(attribute_not_exists(is_redacted) OR is_redacted = :false)"
            ),
            ExpressionAttributeValues={
                ":redacted": REDACTED,
                ":true": True,
                ":false": False,
                ":at": now,
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return "already-redacted"
        raise
    return "redacted"


def redact_iceberg(
    order_code: str,
    table: str,
    now: str,
    apply: bool,
    created_date: str | None = None,
) -> str:
    """Redact the Iceberg row and report whether it was already redacted."""
    date_clause = (
        f" AND CAST(created_date AS varchar) = {sql_literal(created_date)}"
        if created_date
        else ""
    )
    rows = execute_sql(
        f"SELECT is_redacted FROM {table} "
        f"WHERE order_code = {sql_literal(order_code)}{date_clause} LIMIT 1"
    )
    if not rows:
        return "not-found"
    if bool(rows[0][0]):
        return "already-redacted"
    if not apply:
        return "pending"
    execute_sql(
        f"""UPDATE {table}
SET to_name = {sql_literal(REDACTED)},
    to_phone = {sql_literal(REDACTED)},
    to_address = {sql_literal(REDACTED)},
    is_redacted = true,
    redacted_at = from_iso8601_timestamp({sql_literal(now)})
WHERE order_code = {sql_literal(order_code)}{date_clause}
  AND (is_redacted IS NULL OR is_redacted = false)"""
    )
    return "redacted"


def redact_staging_and_refresh_masked(
    order_code: str,
    staging_table: str,
    orders_table: str,
    created_date: str | None = None,
) -> dict[str, str]:
    """Scrub PII in bronze_staging, expire pre-redaction snapshots, and sync local masked fallback."""
    date_clause = (
        f" AND CAST(created_date AS varchar) = {sql_literal(created_date)}"
        if created_date
        else ""
    )
    outcomes: dict[str, str] = {}
    try:
        execute_sql(
            f"""UPDATE {staging_table}
SET to_name = {sql_literal(REDACTED)},
    to_phone = {sql_literal(REDACTED)},
    to_address = {sql_literal(REDACTED)}
WHERE order_code = {sql_literal(order_code)}{date_clause}
  AND (
      (to_name IS NOT NULL AND to_name <> {sql_literal(REDACTED)})
      OR (to_phone IS NOT NULL AND to_phone <> {sql_literal(REDACTED)})
      OR (to_address IS NOT NULL AND to_address <> {sql_literal(REDACTED)})
  )"""
        )
        outcomes["staging"] = "redacted"
    except RuntimeError as exc:
        if "does not exist" in str(exc):
            outcomes["staging"] = "skipped-not-found"
        else:
            raise

    for target in (orders_table, staging_table):
        try:
            execute_sql(
                f"ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '0s')",
                session_properties={"iceberg.expire_snapshots_min_retention": "0s"},
            )
            outcomes[f"snapshots:{target}"] = "expired"
        except (RuntimeError, TypeError):
            outcomes[f"snapshots:{target}"] = "deferred-to-maintenance"

    # If local Trino materialized orders_masked as a fallback table, rebuild it immediately.
    if orders_table.startswith("iceberg."):
        try:
            tables = {r[0] for r in execute_sql("SHOW TABLES FROM iceberg.ghn_analytics")}
            if "orders_masked" in tables:
                import verify_bi_kpis

                verify_bi_kpis.ensure_local_masked_view()
                outcomes["orders_masked"] = "refreshed"
        except Exception:
            outcomes["orders_masked"] = "unchanged"

    return outcomes


def _default_orders_table() -> str:
    if os.environ.get("ORDERS_TABLE_NAME"):
        return os.environ["ORDERS_TABLE_NAME"]
    if os.environ.get("LOCALSTACK_ENDPOINT"):
        return os.environ.get("LOCAL_ORDERS_TABLE_NAME", "ghn-analytics-local-orders")
    return "ghn-analytics-dev-orders"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("order_code")
    parser.add_argument("--created-date", help="YYYY-MM-DD; required when multiple DDB rows match")
    parser.add_argument("--table", default=_default_orders_table())
    parser.add_argument(
        "--iceberg-table",
        default=os.environ.get("ICEBERG_ORDERS_TABLE", "iceberg.ghn_analytics.orders"),
    )
    parser.add_argument(
        "--staging-table",
        default=os.environ.get(
            "ICEBERG_STAGING_TABLE", "iceberg.bronze_staging.normalized_orders"
        ),
    )
    parser.add_argument("--apply", action="store_true", help="perform the redaction; default is dry-run")
    args = parser.parse_args()
    iceberg_table = table_name(args.iceberg_table)
    staging_table = table_name(args.staging_table)

    import boto3

    endpoint = os.environ.get("LOCALSTACK_ENDPOINT")
    ddb_kwargs: dict[str, Any] = {"region_name": os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-1")}
    if endpoint:
        ddb_kwargs.update(
            endpoint_url=endpoint,
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
        )
    ddb_table = boto3.resource("dynamodb", **ddb_kwargs).Table(args.table)
    items = find_order(ddb_table, args.order_code, args.created_date)
    if not items:
        print(f"[FAIL] no DynamoDB order found for {args.order_code}")
        return 1
    if len(items) > 1:
        print("[FAIL] multiple order rows found; rerun with --created-date YYYY-MM-DD")
        return 1

    item = items[0]
    created_date = str(item["sk"])
    now = datetime.now(UTC).isoformat()
    print(f"[{'APPLY' if args.apply else 'DRY-RUN'}] order={args.order_code} created_date={created_date}")
    if not item.get("is_terminal"):
        print("[WARN] order is not yet in a terminal state; redacting will fence further updates")
    print("[INFO] fields: to_name, to_phone, to_address -> REDACTED; is_redacted -> true")
    if not args.apply:
        print("[INFO] no changes made; pass --apply after approval")
        return 0

    ddb_result = redact_ddb(ddb_table, item, now)
    iceberg_result = redact_iceberg(
        args.order_code, iceberg_table, now, apply=True, created_date=created_date
    )
    if iceberg_result == "not-found":
        print(f"[FAIL] Iceberg order not found for {args.order_code}")
        return 1
    extra = redact_staging_and_refresh_masked(
        args.order_code, staging_table, iceberg_table, created_date=created_date
    )
    print(
        f"[PASS] DynamoDB: {ddb_result}; Iceberg: {iceberg_result}; "
        f"Staging: {extra.get('staging', 'n/a')}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
