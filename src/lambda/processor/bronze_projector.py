"""AWS Lambda projector: load S3 Raw order envelopes into Athena Iceberg bronze_staging."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from transformer import (
    PHASE_RANK,
    STATUS_NORMALISATION,
    TERMINAL_STATUSES,
    _compute_delivery_attempt,
    _parse_ts,
)

from shared.lakehouse import athena_client, run_athena, storage_client

logger = logging.getLogger(__name__)
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ORDER_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
ATHENA_QUERY_TIMEOUT_SECONDS = 240.0
_bootstrapped_buckets: set[str] = set()

QUARANTINE_COLUMNS = (
    "event_id",
    "order_code",
    "status",
    "source",
    "failed_rules",
    "error_detail",
    "ingest_time",
    "quarantined_at",
    "raw_sha256",
    "raw_uri",
)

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


def _validate_iso_day(value: str) -> str:
    day = value.strip()
    if not ISO_DATE_RE.fullmatch(day):
        raise ValueError(f"invalid ISO date {value!r}; expected YYYY-MM-DD")
    return day


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float | Decimal):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _to_num(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _timestamp_sql(value: str | None) -> str:
    if value is None:
        return "NULL"
    return f"CAST(from_iso8601_timestamp({_sql_literal(value)}) AT TIME ZONE 'UTC' AS timestamp)"


def _run_athena_query(
    athena: Any,
    sql: str,
    workgroup: str,
    database: str = "ghn_analytics",
    max_wait_seconds: float = ATHENA_QUERY_TIMEOUT_SECONDS,
) -> str:
    resp = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )
    qid = str(resp["QueryExecutionId"])
    deadline = time.monotonic() + max_wait_seconds
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        state = str(status["State"])
        if state == "SUCCEEDED":
            return qid
        if state in ("FAILED", "CANCELLED"):
            reason = status.get("StateChangeReason", "unknown Athena failure")
            raise RuntimeError(f"Athena query {qid} {state}: {reason}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Athena query {qid} timed out after {max_wait_seconds}s")
        time.sleep(1.0)


def _ensure_staging_table(athena: Any, curated_bucket: str, workgroup: str) -> None:
    """Idempotently bootstrap Staging, Silver, Gold, Dimension Iceberg tables & masked view."""
    if curated_bucket in _bootstrapped_buckets:
        return

    staging_ddl = f"""
    CREATE TABLE IF NOT EXISTS bronze_staging.normalized_orders (
        event_id STRING, order_code STRING, client_order_code STRING,
        shop_id STRING, status STRING, event_type STRING, source STRING,
        created_at TIMESTAMP, updated_at TIMESTAMP, delivered_at TIMESTAMP,
        created_date DATE, delivery_attempt INT, phase_rank INT,
        weight DECIMAL(12, 2), shipping_fee DECIMAL(12, 2), cod_amount DECIMAL(12, 2),
        lead_time_hours DECIMAL(8, 2),
        to_name STRING, to_phone STRING, to_address STRING,
        from_province_id INT, to_province_id INT, to_district_id INT,
        service_type_id INT, payment_type_id INT,
        raw_uri STRING, raw_sha256 STRING, ingest_time TIMESTAMP
    )
    LOCATION 's3://{curated_bucket}/iceberg/bronze_staging/normalized_orders/'
    TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
    """
    _run_athena_query(athena, staging_ddl.strip(), workgroup, database="bronze_staging")

    quarantine_ddl = f"""
    CREATE TABLE IF NOT EXISTS bronze_staging.quarantine_records (
        event_id STRING, order_code STRING, status STRING, source STRING,
        failed_rules STRING, error_detail STRING,
        ingest_time TIMESTAMP, quarantined_at TIMESTAMP,
        raw_sha256 STRING, raw_uri STRING
    )
    LOCATION 's3://{curated_bucket}/iceberg/bronze_staging/quarantine_records/'
    TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
    """
    _run_athena_query(athena, quarantine_ddl.strip(), workgroup, database="bronze_staging")

    analytics_ddls = (
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.order_events (
            order_code STRING, status STRING, updated_at TIMESTAMP,
            created_date DATE, event_id STRING, delivery_attempt INT,
            phase_rank INT, ingested_at TIMESTAMP, raw_uri STRING
        )
        PARTITIONED BY (created_date)
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/order_events/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.orders (
            order_code STRING, client_order_code STRING, shop_id STRING,
            status STRING, is_terminal BOOLEAN, delivery_attempt INT,
            phase_rank INT, created_at TIMESTAMP, created_date DATE,
            updated_at TIMESTAMP, delivered_at TIMESTAMP,
            weight DECIMAL(12, 2), shipping_fee DECIMAL(12, 2),
            cod_amount DECIMAL(12, 2), lead_time_hours DECIMAL(8, 2),
            to_name STRING, to_phone STRING, to_address STRING,
            is_redacted BOOLEAN, redacted_at TIMESTAMP,
            from_province_id INT, to_province_id INT, to_district_id INT,
            service_type_id INT, payment_type_id INT, ingested_at TIMESTAMP,
            raw_uri STRING
        )
        PARTITIONED BY (created_date, bucket(16, order_code))
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/orders/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.delivery_kpis (
            created_date DATE, total_orders INT, delivered_orders INT,
            first_attempt_delivered INT, first_attempt_completed INT,
            returned_orders INT, failed_orders INT, mature_cohort_orders INT,
            avg_lead_time_hours DOUBLE, fadr_pct DOUBLE, return_rate_pct DOUBLE,
            total_cod_amount DECIMAL(14, 2), total_shipping_fee DECIMAL(14, 2),
            aggregated_at TIMESTAMP
        )
        PARTITIONED BY (created_date)
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/delivery_kpis/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.dim_shops (
            shop_id STRING, shop_name STRING, category STRING,
            origin_province_id INT, tier STRING, is_live_sandbox BOOLEAN,
            updated_at TIMESTAMP
        )
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/dim_shops/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.dim_provinces (
            province_id INT, province_name STRING, region STRING,
            updated_at TIMESTAMP
        )
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/dim_provinces/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.dim_services (
            service_type_id INT, service_name STRING,
            sla_intra_region_hours DOUBLE, sla_inter_region_hours DOUBLE,
            updated_at TIMESTAMP
        )
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/dim_services/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.shop_daily_kpis (
            created_date DATE, shop_id STRING, shop_name STRING,
            category STRING, tier STRING, total_orders INT,
            delivered_orders INT, first_attempt_delivered INT,
            first_attempt_completed INT, returned_orders INT,
            failed_orders INT, mature_cohort_orders INT,
            sla_met_orders INT, sla_evaluated_orders INT,
            sla_compliance_pct DOUBLE, avg_lead_time_hours DOUBLE,
            fadr_pct DOUBLE, return_rate_pct DOUBLE,
            total_cod_amount DECIMAL(14, 2), total_shipping_fee DECIMAL(14, 2),
            aggregated_at TIMESTAMP
        )
        PARTITIONED BY (created_date)
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/shop_daily_kpis/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        f"""
        CREATE TABLE IF NOT EXISTS ghn_analytics.route_kpis (
            created_date DATE, from_province_id INT, from_province_name STRING,
            from_region STRING, to_province_id INT, to_province_name STRING,
            to_region STRING, service_type_id INT, service_name STRING,
            is_inter_region BOOLEAN, total_orders INT, delivered_orders INT,
            returned_orders INT, sla_met_orders INT, sla_evaluated_orders INT,
            sla_compliance_pct DOUBLE, avg_lead_time_hours DOUBLE,
            fadr_pct DOUBLE, return_rate_pct DOUBLE,
            total_cod_amount DECIMAL(14, 2), total_shipping_fee DECIMAL(14, 2),
            aggregated_at TIMESTAMP
        )
        PARTITIONED BY (created_date)
        LOCATION 's3://{curated_bucket}/iceberg/ghn_analytics/route_kpis/'
        TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'PARQUET')
        """,
        """
        CREATE OR REPLACE VIEW ghn_analytics.orders_masked AS
        SELECT
            order_code, client_order_code, shop_id, status, is_terminal,
            delivery_attempt, phase_rank, created_at, created_date,
            updated_at, delivered_at, weight, shipping_fee, cod_amount,
            lead_time_hours,
            CASE
                WHEN to_name IS NULL OR TRIM(to_name) = '' THEN NULL
                WHEN to_name = 'REDACTED' THEN 'REDACTED'
                ELSE CONCAT(SUBSTR(TRIM(to_name), 1, 1), '***')
            END AS to_name_masked,
            CASE
                WHEN to_phone IS NULL OR TRIM(to_phone) = '' THEN NULL
                WHEN to_phone = 'REDACTED' THEN 'REDACTED'
                WHEN LENGTH(TRIM(to_phone)) <= 5 THEN '*****'
                ELSE CONCAT(
                    SUBSTR(TRIM(to_phone), 1, 3),
                    '*****',
                    SUBSTR(TRIM(to_phone), LENGTH(TRIM(to_phone)) - 1, 2)
                )
            END AS to_phone_masked,
            from_province_id, to_province_id, to_district_id,
            service_type_id, payment_type_id, ingested_at
        FROM ghn_analytics.orders
        """,
    )
    for ddl in analytics_ddls:
        _run_athena_query(athena, ddl.strip(), workgroup, database="ghn_analytics")

    _bootstrapped_buckets.add(curated_bucket)


def validate_bronze_record(order: Any) -> list[tuple[str, str]]:
    """Return Data Quality violations `(rule_code, detail)` for an order envelope."""
    if not isinstance(order, dict):
        return [("INVALID_DATA_TYPE", f"expected JSON object, got {type(order).__name__}")]

    violations: list[tuple[str, str]] = []
    raw_code = order.get("order_code")
    code = str(raw_code).strip() if raw_code not in (None, "") else ""
    if not code:
        violations.append(("MISSING_REQUIRED_FIELD", "missing order_code"))
    elif ".." in code or not ORDER_CODE_RE.fullmatch(code):
        violations.append(("INVALID_DATA_TYPE", f"invalid order_code={raw_code!r}"))

    raw_status = order.get("status")
    status = str(raw_status).strip() if raw_status not in (None, "") else ""
    known_statuses = (
        set(STATUS_NORMALISATION.keys())
        | set(STATUS_NORMALISATION.values())
        | set(TERMINAL_STATUSES)
        | set(PHASE_RANK.keys())
    )
    if not status:
        violations.append(("MISSING_REQUIRED_FIELD", "missing status"))
    elif status not in known_statuses:
        violations.append(("UNKNOWN_STATUS", f"unknown status={raw_status!r}"))

    raw_created = order.get("created_at")
    created_dt = _parse_ts(raw_created)
    if raw_created in (None, ""):
        violations.append(("MISSING_REQUIRED_FIELD", "missing created_at"))
    elif created_dt is None:
        violations.append(("INVALID_DATA_TYPE", f"unparseable created_at={raw_created!r}"))

    delivered_dt = None
    for ts_field in ("updated_at", "delivered_at"):
        raw_ts = order.get(ts_field)
        if raw_ts not in (None, ""):
            parsed_dt = _parse_ts(raw_ts)
            if parsed_dt is None:
                violations.append(("INVALID_DATA_TYPE", f"unparseable {ts_field}={raw_ts!r}"))
            elif ts_field == "delivered_at":
                delivered_dt = parsed_dt

    decimal_ranges = (
        ("weight", Decimal("0"), Decimal("1000000")),
        ("shipping_fee", Decimal("0"), Decimal("100000000")),
        ("cod_amount", Decimal("0"), Decimal("500000000")),
        ("lead_time_hours", Decimal("0"), Decimal("720")),
    )
    explicit_lead: Decimal | None = None
    for field_name, min_val, max_val in decimal_ranges:
        raw_val = order.get(field_name)
        if raw_val in (None, ""):
            continue
        parsed_num = _to_num(raw_val)
        if parsed_num is None or not parsed_num.is_finite():
            violations.append(("INVALID_DATA_TYPE", f"{field_name}={raw_val!r} is not a finite number"))
            continue
        if parsed_num < min_val or parsed_num > max_val:
            violations.append(
                ("OUT_OF_RANGE", f"{field_name}={parsed_num} outside [{min_val}, {max_val}]")
            )
        elif field_name == "lead_time_hours":
            explicit_lead = parsed_num

    if (
        explicit_lead is None
        and created_dt is not None
        and delivered_dt is not None
        and delivered_dt >= created_dt
    ):
        computed_hours = Decimal(str(round((delivered_dt - created_dt).total_seconds() / 3600, 2)))
        if computed_hours > Decimal("720"):
            violations.append(
                ("OUT_OF_RANGE", f"computed lead_time_hours={computed_hours} exceeds 720")
            )

    int_ranges = (
        ("from_province_id", 0, 100000),
        ("to_province_id", 0, 100000),
        ("to_district_id", 0, 1000000),
        ("service_type_id", 0, 1000),
        ("payment_type_id", 0, 1000),
    )
    for field_name, min_int, max_int in int_ranges:
        raw_val = order.get(field_name)
        if raw_val in (None, ""):
            continue
        parsed_int = _to_int(raw_val)
        if parsed_int is None or (isinstance(raw_val, float) and not raw_val.is_integer()):
            violations.append(("INVALID_DATA_TYPE", f"{field_name}={raw_val!r} is not an integer"))
            continue
        if parsed_int < min_int or parsed_int > max_int:
            violations.append(
                ("OUT_OF_RANGE", f"{field_name}={parsed_int} outside [{min_int}, {max_int}]")
            )

    return violations


def build_quarantine_values_sql(
    order: Any,
    *,
    violations: list[tuple[str, str]],
    raw_uri: str,
    raw_bytes: bytes,
    source: str,
    ingested_at: str | None,
    record_idx: int = 0,
) -> str:
    """Build one SQL VALUES tuple string for `bronze_staging.quarantine_records`."""
    event_id = hashlib.sha256(f"{raw_uri}#{record_idx}".encode()).hexdigest()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    ingest_dt = _parse_ts(ingested_at) or datetime.now(UTC)
    rule_codes = ",".join(dict.fromkeys(code for code, _ in violations))
    detail_msg = "; ".join(f"{code}: {msg}" for code, msg in violations)[:1000]
    order_code = (
        str(order.get("order_code"))
        if isinstance(order, dict) and order.get("order_code") is not None
        else None
    )
    status = (
        str(order.get("status"))
        if isinstance(order, dict) and order.get("status") is not None
        else None
    )
    values = [
        _sql_literal(event_id),
        _sql_literal(order_code),
        _sql_literal(status),
        _sql_literal(source),
        _sql_literal(rule_codes),
        _sql_literal(detail_msg),
        _timestamp_sql(ingest_dt.isoformat()),
        "CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp)",
        _sql_literal(raw_sha),
        _sql_literal(raw_uri),
    ]
    return f"({', '.join(values)})"


def build_staging_values_sql(
    order: dict[str, Any],
    *,
    raw_uri: str,
    raw_bytes: bytes,
    source: str,
    ingested_at: str | None,
    record_idx: int = 0,
) -> str:
    """Build one SQL VALUES tuple string for `bronze_staging.normalized_orders`."""
    code = str(order["order_code"])
    created_dt = _parse_ts(order.get("created_at"))
    delivered_dt = _parse_ts(order.get("delivered_at"))
    updated_dt = _parse_ts(order.get("updated_at")) or delivered_dt or created_dt or datetime.now(UTC)
    ingest_dt = _parse_ts(ingested_at) or datetime.now(UTC)
    status = str(order.get("status", ""))

    attempt = _compute_delivery_attempt(order, updated_dt)
    phase = int(order["phase_rank"]) if order.get("phase_rank") is not None else PHASE_RANK.get(status, 0)
    lead_time = _to_num(order.get("lead_time_hours"))
    if lead_time is not None and lead_time < 0:
        lead_time = None
    if (
        lead_time is None
        and created_dt is not None
        and delivered_dt is not None
        and delivered_dt >= created_dt
    ):
        lead_time = Decimal(str(round((delivered_dt - created_dt).total_seconds() / 3600, 2)))

    event_id = hashlib.sha256(f"{raw_uri}#{record_idx}".encode()).hexdigest()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()

    created_iso = created_dt.isoformat() if created_dt else None
    updated_iso = updated_dt.isoformat()
    delivered_iso = delivered_dt.isoformat() if delivered_dt else None
    created_date = created_iso[:10] if created_iso else None

    raw_shop_id = order.get("shop_id")
    shop_id = str(raw_shop_id).strip() if raw_shop_id not in (None, "") else None

    values = [
        _sql_literal(event_id),
        _sql_literal(code),
        _sql_literal(order.get("client_order_code")),
        _sql_literal(shop_id),
        _sql_literal(status),
        _sql_literal(order.get("event_type")),
        _sql_literal(source),
        _timestamp_sql(created_iso),
        _timestamp_sql(updated_iso),
        _timestamp_sql(delivered_iso),
        f"DATE {_sql_literal(created_date)}" if created_date else "NULL",
        _sql_literal(attempt),
        _sql_literal(phase),
        _sql_literal(_to_num(order.get("weight"))),
        _sql_literal(_to_num(order.get("shipping_fee"))),
        _sql_literal(_to_num(order.get("cod_amount"))),
        _sql_literal(lead_time),
        _sql_literal(order.get("to_name")),
        _sql_literal(order.get("to_phone")),
        _sql_literal(order.get("to_address")),
        _sql_literal(_to_int(order.get("from_province_id"))),
        _sql_literal(_to_int(order.get("to_province_id"))),
        _sql_literal(_to_int(order.get("to_district_id"))),
        _sql_literal(_to_int(order.get("service_type_id"))),
        _sql_literal(_to_int(order.get("payment_type_id"))),
        _sql_literal(raw_uri),
        _sql_literal(raw_sha),
        _timestamp_sql(ingest_dt.isoformat()),
    ]
    return f"({', '.join(values)})"


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Project S3 Raw webhook/reconciliation envelopes into Athena bronze_staging."""
    requested_day = (event or {}).get("date")
    if requested_day:
        day = date.fromisoformat(_validate_iso_day(str(requested_day)))
        first_day = day
    else:
        day = datetime.now(UTC).date()
        first_day = day - timedelta(days=1)
    raw_bucket = os.environ["RAW_BUCKET_NAME"]
    curated_bucket = os.environ.get("CURATED_BUCKET_NAME") or os.environ.get("LAKEHOUSE_BUCKET") or raw_bucket
    workgroup = os.environ.get("ATHENA_WORKGROUP", "ghn-analytics")

    s3 = storage_client()
    athena = athena_client()
    _ensure_staging_table(athena, curated_bucket, workgroup)

    webhook_days = [day] if first_day == day else [first_day, day]
    prefixes = (*[f"raw/webhook/{d}/" for d in webhook_days], "raw/reconciliation/")
    tuples: list[str] = []
    quarantine_tuples: list[str] = []
    scanned_objects = 0

    for prefix in prefixes:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=raw_bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if prefix == "raw/reconciliation/" and not first_day <= obj["LastModified"].date() <= day:
                    continue
                key = str(obj["Key"])
                scanned_objects += 1
                raw_bytes = s3.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
                raw_uri = f"s3://{raw_bucket}/{key}"
                source = "ghn_reconciliation" if "reconciliation/" in key else "ghn_webhook"
                try:
                    payload = json.loads(raw_bytes)
                except json.JSONDecodeError as exc:
                    quarantine_tuples.append(
                        build_quarantine_values_sql(
                            {},
                            violations=[("INVALID_JSON", f"malformed JSON payload: {exc.msg}")],
                            raw_uri=raw_uri,
                            raw_bytes=raw_bytes,
                            source=source,
                            ingested_at=None,
                            record_idx=0,
                        )
                    )
                    continue
                records = payload.get("records", [payload]) if isinstance(payload, dict) else list(payload)
                ingested_at = payload.get("ingested_at") if isinstance(payload, dict) else None
                for idx, order in enumerate(records):
                    violations = validate_bronze_record(order)
                    if violations:
                        quarantine_tuples.append(
                            build_quarantine_values_sql(
                                order,
                                violations=violations,
                                raw_uri=raw_uri,
                                raw_bytes=raw_bytes,
                                source=source,
                                ingested_at=ingested_at,
                                record_idx=idx,
                            )
                        )
                    else:
                        tuples.append(
                            build_staging_values_sql(
                                order,
                                raw_uri=raw_uri,
                                raw_bytes=raw_bytes,
                                source=source,
                                ingested_at=ingested_at,
                                record_idx=idx,
                            )
                        )

    col_list = ", ".join(STAGING_COLUMNS)
    insert_list = ", ".join(f"s.{c}" for c in STAGING_COLUMNS)
    batch_size = 25
    for start in range(0, len(tuples), batch_size):
        chunk = ", ".join(tuples[start : start + batch_size])
        merge_sql = (
            f"MERGE INTO bronze_staging.normalized_orders t "
            f"USING (VALUES {chunk}) s ({col_list}) "
            f"ON t.event_id = s.event_id "
            f"WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({insert_list})"
        )
        run_athena(merge_sql, client=athena, workgroup=workgroup, database="bronze_staging")

    q_col_list = ", ".join(QUARANTINE_COLUMNS)
    q_insert_list = ", ".join(f"s.{c}" for c in QUARANTINE_COLUMNS)
    for start in range(0, len(quarantine_tuples), batch_size):
        chunk = ", ".join(quarantine_tuples[start : start + batch_size])
        q_merge_sql = (
            f"MERGE INTO bronze_staging.quarantine_records t "
            f"USING (VALUES {chunk}) s ({q_col_list}) "
            f"ON t.event_id = s.event_id "
            f"WHEN NOT MATCHED THEN INSERT ({q_col_list}) VALUES ({q_insert_list})"
        )
        run_athena(q_merge_sql, client=athena, workgroup=workgroup, database="bronze_staging")

    logger.info(
        "bronze projection complete date=%s objects=%s rows=%s quarantined=%s",
        day.isoformat(),
        scanned_objects,
        len(tuples),
        len(quarantine_tuples),
    )
    return {
        "date": day.isoformat(),
        "scanned_objects": scanned_objects,
        "projected_rows": len(tuples),
        "quarantined_rows": len(quarantine_tuples),
    }
