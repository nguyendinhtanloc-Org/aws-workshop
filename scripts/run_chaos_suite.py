#!/usr/bin/env python3
"""Run Member 5's 6 Black-Box Chaos Test Cases (TC-01 through TC-06).

Verifies pipeline invariants end-to-end against LocalStack + MinIO + Trino:
  TC-01: Content & count reconciliation across Source -> DynamoDB -> Iceberg (MD5 + Drift 0.00%)
  TC-02: Retry delivery loop (delivering attempt 1 -> delivery_fail -> delivering attempt 2 -> delivered)
  TC-03: Out-of-order stale event immunity (delivered @ 11:00 rejects delivering @ 11:05, 0 DLQ growth)
  TC-04: Idempotent event log replay (re-running order_events MERGE adds 0 duplicate rows)
  TC-05: Fencing lease contention (2 workers race on DynamoDB lease; stale fencing_token rejected)
  TC-06: Iceberg small-files compaction (OPTIMIZE merges micro-files with zero row loss)

Usage:
    python3 scripts/run_chaos_suite.py
    python3 scripts/run_chaos_suite.py --tc01-count 20 --report-json /tmp/chaos_report.json
    python3 scripts/run_chaos_suite.py --cases TC-02 TC-03 TC-05
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT / "scripts"
for extra in (str(ROOT / "src"), str(SCRIPTS_DIR)):
    if extra not in sys.path:
        sys.path.insert(0, extra)

with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")

import project_bronze_to_staging  # noqa: E402
import reconcile_pipeline  # noqa: E402
import run_lakehouse_local  # noqa: E402
import simulate_webhook  # noqa: E402

from shared.trino_client import execute_sql  # noqa: E402

REGION = "ap-southeast-1"
ALL_CASES = ("TC-01", "TC-02", "TC-03", "TC-04", "TC-05", "TC-06")


def _load_module(name: str, path: Path) -> Any:
    parent = str(path.parent)
    if parent not in sys.path:
        sys.path.insert(0, parent)
    spec = importlib.util.spec_from_file_location(name, str(path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {name} from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _configure_local_env() -> dict[str, str]:
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    orders_table = os.environ.get("LOCAL_ORDERS_TABLE_NAME", "ghn-analytics-local-orders")
    state_table = os.environ.get("LOCAL_STATE_TABLE_NAME", "ghn-analytics-local-state")
    dlq_name = os.environ.get("LOCAL_DLQ_NAME", "ghn-analytics-local-dlq")
    os.environ.update(
        {
            "AWS_ENDPOINT_URL": endpoint,
            "AWS_DEFAULT_REGION": REGION,
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "ORDERS_TABLE_NAME": orders_table,
            "MINIO_ENDPOINT": os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"),
            "MINIO_ACCESS_KEY": os.environ.get("MINIO_ACCESS_KEY", "admin"),
            "MINIO_SECRET_KEY": os.environ.get("MINIO_SECRET_KEY", "password123"),
            "MINIO_BRONZE_BUCKET": os.environ.get("MINIO_BRONZE_BUCKET", "warehouse"),
            "TRINO_ENDPOINT": os.environ.get("TRINO_ENDPOINT", "http://localhost:8080"),
        }
    )
    return {
        "endpoint": endpoint,
        "orders_table": orders_table,
        "state_table": state_table,
        "dlq_name": dlq_name,
    }


def _make_runtime(cfg: dict[str, str]) -> dict[str, Any]:
    import boto3

    ddb = boto3.resource(
        "dynamodb",
        endpoint_url=cfg["endpoint"],
        region_name=REGION,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    sqs = boto3.client(
        "sqs",
        endpoint_url=cfg["endpoint"],
        region_name=REGION,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    dlq_url = sqs.get_queue_url(QueueName=cfg["dlq_name"])["QueueUrl"]
    os.environ["DLQ_URL"] = dlq_url

    webhook_mod = _load_module("_chaos_webhook", ROOT / "src" / "lambda" / "ingestor" / "webhook_handler.py")
    reconciler_mod = _load_module("_chaos_reconciler", ROOT / "src" / "lambda" / "ingestor" / "reconciler.py")
    processor_mod = _load_module("_chaos_processor", ROOT / "src" / "lambda" / "processor" / "handler.py")
    processor_mod.ORDERS_TABLE = cfg["orders_table"]
    processor_mod.DLQ_URL = dlq_url
    processor_mod._clients["table"] = ddb.Table(cfg["orders_table"])
    processor_mod._clients["sqs"] = sqs

    return {
        "ddb": ddb,
        "sqs": sqs,
        "orders_table": ddb.Table(cfg["orders_table"]),
        "state_table": ddb.Table(cfg["state_table"]),
        "dlq_url": dlq_url,
        "webhook": webhook_mod,
        "reconciler": reconciler_mod,
        "processor": processor_mod,
    }


def _ingest_webhook_events(
    runtime: dict[str, Any],
    events: list[dict[str, Any]],
    *,
    source_tag: str,
) -> list[dict[str, Any]]:
    """Normalise webhook payloads and feed them through Lambda Processor (DDB + MinIO Bronze)."""
    stats_list: list[dict[str, Any]] = []
    for idx, raw in enumerate(events):
        normalised = runtime["webhook"].parse_webhook_payload(raw)
        now_iso = datetime.now(UTC).isoformat()
        msg_id = f"{source_tag}-{normalised['order_code']}-{idx}-{uuid.uuid4().hex[:8]}"
        sqs_event = {
            "Records": [
                {
                    "eventSource": "aws:sqs",
                    "messageId": msg_id,
                    "attributes": {"SentTimestamp": str(int(time.time() * 1000))},
                    "messageAttributes": {
                        "source": {"stringValue": source_tag},
                        "ingest_time": {"stringValue": now_iso},
                    },
                    "body": json.dumps(normalised, ensure_ascii=False, default=str),
                }
            ]
        }
        stats_list.append(runtime["processor"].lambda_handler(sqs_event, None))
    return stats_list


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


def _project_missing_bronze_events(day: str) -> int:
    """Incrementally project only Bronze events not yet in normalized_orders (fast batch)."""
    from urllib.parse import urlsplit

    import boto3
    from botocore.config import Config

    q = project_bronze_to_staging.q
    existing = {
        str(row[0])
        for row in execute_sql(
            "SELECT event_id FROM iceberg.bronze_staging.normalized_orders"
        )
    }
    try:
        rows = execute_sql(
            "SELECT event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 "
            "FROM iceberg.bronze_staging.ghn_events "
            f"WHERE ingest_date >= DATE '{day}' OR event_date = DATE '{day}'"
        )
    except RuntimeError as exc:
        if "does not exist" in str(exc):
            return 0
        raise
    pending = [row for row in rows if str(row[0]) not in existing]
    if not pending:
        return 0

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    access = os.environ.get("MINIO_ACCESS_KEY", "admin")
    secret = os.environ.get("MINIO_SECRET_KEY", "password123")
    default_bucket = os.environ.get("MINIO_BRONZE_BUCKET", "warehouse")
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )

    value_rows: list[str] = []
    for event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 in pending:
        parsed_uri = urlsplit(str(raw_uri))
        obj_bucket = parsed_uri.netloc or default_bucket
        key = parsed_uri.path.lstrip("/")
        order = json.loads(s3.get_object(Bucket=obj_bucket, Key=key)["Body"].read())
        staged = project_bronze_to_staging.project_record(
            order,
            event_id=str(event_id),
            source=str(source),
            ingest_time=ingest_time,
            raw_uri=str(raw_uri),
            raw_sha256=str(raw_sha256),
        )
        if staged["created_date"] != day and str(ingest_date) != day:
            continue
        vals = [
            q(staged["event_id"]),
            q(staged["order_code"]),
            q(staged["client_order_code"]),
            q(staged["shop_id"]),
            q(staged["status"]),
            q(staged["event_type"]),
            q(staged["source"]),
            f"from_iso8601_timestamp({q(staged['created_at'])})" if staged["created_at"] else "NULL",
            f"from_iso8601_timestamp({q(staged['updated_at'])})" if staged["updated_at"] else "NULL",
            f"from_iso8601_timestamp({q(staged['delivered_at'])})" if staged["delivered_at"] else "NULL",
            f"DATE {q(staged['created_date'])}" if staged["created_date"] else "NULL",
            q(staged["delivery_attempt"]),
            q(staged["phase_rank"]),
            q(staged["weight"]),
            q(staged["shipping_fee"]),
            q(staged["cod_amount"]),
            q(staged["lead_time_hours"]),
            q(staged["to_name"]),
            q(staged["to_phone"]),
            q(staged["to_address"]),
            q(staged["from_province_id"]),
            q(staged["to_province_id"]),
            q(staged["to_district_id"]),
            q(staged["service_type_id"]),
            q(staged["payment_type_id"]),
            q(staged["raw_uri"]),
            q(staged["raw_sha256"]),
            f"from_iso8601_timestamp({q(staged['ingest_time'])})"
            if staged["ingest_time"]
            else "current_timestamp",
        ]
        value_rows.append(f"({', '.join(vals)})")

    if not value_rows:
        return 0

    col_list = ", ".join(STAGING_COLUMNS)
    chunk_size = 25
    for start in range(0, len(value_rows), chunk_size):
        chunk = ", ".join(value_rows[start : start + chunk_size])
        execute_sql(
            f"INSERT INTO iceberg.bronze_staging.normalized_orders ({col_list}) VALUES {chunk}"
        )
    return len(value_rows)


def _refresh_lakehouse(day: str, *, with_gold: bool = True) -> None:
    _project_missing_bronze_events(day)
    run_lakehouse_local.silver_order_events(day)
    run_lakehouse_local.silver_orders(day)
    if with_gold:
        run_lakehouse_local.gold_kpis(day)
        run_lakehouse_local.gold_shop_kpis(day)
        run_lakehouse_local.gold_route_kpis(day)


def _dlq_depth(runtime: dict[str, Any]) -> int:
    attrs = runtime["sqs"].get_queue_attributes(
        QueueUrl=runtime["dlq_url"],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return int(attrs.get("ApproximateNumberOfMessages", "0")) + int(
        attrs.get("ApproximateNumberOfMessagesNotVisible", "0")
    )


def run_tc01(runtime: dict[str, Any], cfg: dict[str, str], run_id: str, day: str, count: int) -> dict[str, Any]:
    """TC-01: Inject multi-flow chaos orders (incl. out-of-order & clock skew) and reconcile MD5/counts."""
    flows = ("happy_path", "retry_delivery", "return_to_sender", "cancelled_early")
    base_dt = datetime.fromisoformat(f"{day}T06:00:00+00:00")
    prefix = f"CHAOS-{run_id}-TC01-"
    all_events: list[dict[str, Any]] = []

    for i in range(1, count + 1):
        code = f"{prefix}{i:05d}"
        flow = flows[(i - 1) % len(flows)]
        inject_skew = i % 3 == 0
        order_events = simulate_webhook.generate_order_history(
            order_code=code,
            flow_type=flow,
            base_time=base_dt + timedelta(minutes=i),
            inject_clock_skew=inject_skew,
        )
        # Swap terminal & prior event on every 2nd order to test out-of-order convergence
        if i % 2 == 0 and len(order_events) >= 2:
            order_events[-1], order_events[-2] = order_events[-2], order_events[-1]
        for ev in order_events:
            ev["ToProvinceId"] = 201 + (i % 4)
            ev["to_province_id"] = 201 + (i % 4)
            ev["to_district_id"] = 1442 + (i % 4)
        all_events.extend(order_events)

    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", encoding="utf-8", delete=False) as tmp:
        jsonl_path = Path(tmp.name)
        for ev in all_events:
            tmp.write(json.dumps(ev, ensure_ascii=False) + "\n")

    try:
        _ingest_webhook_events(runtime, all_events, source_tag="chaos_tc01")
        _refresh_lakehouse(day, with_gold=True)
        expected = reconcile_pipeline.load_expected_orders_from_jsonl(
            jsonl_path, prefix=prefix, date_filter=day
        )
        ddb_orders = reconcile_pipeline.fetch_ddb_orders(
            cfg["orders_table"], cfg["endpoint"], prefix=prefix, date_filter=day
        )
        iceberg_orders = reconcile_pipeline.fetch_iceberg_orders(prefix=prefix, date_filter=day)
        report = reconcile_pipeline.compare_layers(
            expected_orders=expected,
            ddb_orders=ddb_orders,
            iceberg_orders=iceberg_orders,
        )
    finally:
        jsonl_path.unlink(missing_ok=True)

    return {
        "id": "TC-01",
        "name": "Content & Count Reconciliation (MD5 + Zero Drift)",
        "passed": report["passed"],
        "detail": (
            f"orders={count} events={len(all_events)} "
            f"counts={report['counts']} drift={report['drift_pct']:.2f}% "
            f"md5={report['checksums_md5']['dynamodb']}"
        ),
        "metrics": report,
    }


def run_tc02(runtime: dict[str, Any], run_id: str, day: str) -> dict[str, Any]:
    """TC-02: Retry delivery loop -> delivering (1) -> fail (1) -> delivering (2) -> delivered (2)."""
    code = f"CHAOS-{run_id}-TC02"
    base = datetime.fromisoformat(f"{day}T08:00:00+00:00")
    steps = [
        ("ready_to_pick", 0),
        ("delivering", 2),
        ("delivery_fail", 4),
        ("delivering", 6),
        ("delivered", 8),
    ]
    log: list[dict[str, str]] = []
    events: list[dict[str, Any]] = []
    for status, hours in steps:
        ts = (base + timedelta(hours=hours)).isoformat()
        log.append({"status": status, "updated_date": ts})
        ev: dict[str, Any] = {
            "OrderCode": code,
            "Status": status,
            "Type": "create" if hours == 0 else "switch_status",
            "CreatedDate": base.isoformat(),
            "Time": ts,
            "TotalFee": 30000,
            "CODAmount": 200000,
            "Weight": 900,
            "ToName": "Nguyen Van Retry",
            "ToPhone": "0901234567",
            "ToAddress": "123 Le Loi, Q1",
            "to_province_id": 202,
            "to_district_id": 1442,
            "log": list(log),
        }
        if status == "delivered":
            ev["FinishDate"] = ts
        events.append(ev)

    _ingest_webhook_events(runtime, events, source_tag="chaos_tc02")
    _refresh_lakehouse(day, with_gold=False)

    ddb_item = runtime["orders_table"].get_item(
        Key={"pk": f"ORDER#{code}", "sk": day}, ConsistentRead=True
    ).get("Item") or {}
    iceberg_rows = execute_sql(
        f"SELECT status, is_terminal, delivery_attempt FROM iceberg.ghn_analytics.orders "
        f"WHERE order_code = '{code}' AND created_date = DATE '{day}'"
    )

    ddb_ok = (
        ddb_item.get("status") == "delivered"
        and ddb_item.get("is_terminal") is True
        and int(ddb_item.get("delivery_attempt", 0)) == 2
    )
    iceberg_ok = (
        len(iceberg_rows) == 1
        and iceberg_rows[0][0] == "delivered"
        and iceberg_rows[0][1] is True
        and int(iceberg_rows[0][2]) == 2
    )
    return {
        "id": "TC-02",
        "name": "Retry Delivery Loop (Attempt 2 Delivered)",
        "passed": ddb_ok and iceberg_ok,
        "detail": f"ddb=({ddb_item.get('status')}, attempt={ddb_item.get('delivery_attempt')}) iceberg={iceberg_rows}",
    }


def run_tc03(runtime: dict[str, Any], run_id: str, day: str) -> dict[str, Any]:
    """TC-03: Out-of-order stale event immunity (delivered @ 11:00 rejects delivering @ 11:05, 0 DLQ)."""
    code = f"CHAOS-{run_id}-TC03"
    created = f"{day}T08:00:00+00:00"
    delivered_ts = f"{day}T11:00:00+00:00"
    stale_ts = f"{day}T11:05:00+00:00"

    dlq_before = _dlq_depth(runtime)
    delivered_event = {
        "OrderCode": code,
        "Status": "delivered",
        "Type": "switch_status",
        "CreatedDate": created,
        "Time": delivered_ts,
        "FinishDate": delivered_ts,
        "TotalFee": 28000,
        "CODAmount": 150000,
        "Weight": 700,
        "ToName": "Tran Thi Terminal",
        "ToPhone": "0908887766",
        "ToAddress": "45 Nguyen Hue, Q1",
        "to_province_id": 202,
        "log": [
            {"status": "ready_to_pick", "updated_date": created},
            {"status": "delivering", "updated_date": f"{day}T10:00:00+00:00"},
            {"status": "delivered", "updated_date": delivered_ts},
        ],
    }
    stale_delivering_event = {
        "OrderCode": code,
        "Status": "delivering",
        "Type": "switch_status",
        "CreatedDate": created,
        "Time": stale_ts,
        "TotalFee": 28000,
        "CODAmount": 150000,
        "Weight": 700,
        "ToName": "Tran Thi Terminal",
        "ToPhone": "0908887766",
        "ToAddress": "45 Nguyen Hue, Q1",
        "to_province_id": 202,
        "log": [
            {"status": "ready_to_pick", "updated_date": created},
            {"status": "delivering", "updated_date": stale_ts},
        ],
    }

    stats_first, stats_second = _ingest_webhook_events(
        runtime, [delivered_event, stale_delivering_event], source_tag="chaos_tc03"
    )
    _refresh_lakehouse(day, with_gold=True)
    dlq_after = _dlq_depth(runtime)

    ddb_item = runtime["orders_table"].get_item(
        Key={"pk": f"ORDER#{code}", "sk": day}, ConsistentRead=True
    ).get("Item") or {}
    iceberg_rows = execute_sql(
        f"SELECT status, is_terminal FROM iceberg.ghn_analytics.orders "
        f"WHERE order_code = '{code}' AND created_date = DATE '{day}'"
    )

    passed = (
        stats_first.get("written") == 1
        and stats_second.get("duplicates") == 1
        and stats_second.get("failed") == 0
        and dlq_after == dlq_before
        and ddb_item.get("status") == "delivered"
        and ddb_item.get("is_terminal") is True
        and len(iceberg_rows) == 1
        and iceberg_rows[0][0] == "delivered"
        and iceberg_rows[0][1] is True
    )
    return {
        "id": "TC-03",
        "name": "Out-of-Order Stale Event Immunity & Zero DLQ Pollution",
        "passed": passed,
        "detail": (
            f"stale_stats={stats_second} dlq={dlq_before}->{dlq_after} "
            f"ddb_status={ddb_item.get('status')} iceberg={iceberg_rows}"
        ),
    }


def run_tc04(day: str) -> dict[str, Any]:
    """TC-04: Idempotent Event Log (replaying MERGE INTO order_events adds 0 duplicate rows)."""
    before = execute_sql(
        f"SELECT count(*), count(DISTINCT event_id) FROM iceberg.ghn_analytics.order_events "
        f"WHERE created_date = DATE '{day}'"
    )[0]
    run_lakehouse_local.silver_order_events(day)
    after = execute_sql(
        f"SELECT count(*), count(DISTINCT event_id) FROM iceberg.ghn_analytics.order_events "
        f"WHERE created_date = DATE '{day}'"
    )[0]

    passed = (
        int(before[0]) > 0
        and int(before[0]) == int(after[0])
        and int(after[0]) == int(after[1])
    )
    return {
        "id": "TC-04",
        "name": "Idempotent Event Log (Zero Duplicate Rows on Replay)",
        "passed": passed,
        "detail": f"before=(rows={before[0]}, distinct={before[1]}) after=(rows={after[0]}, distinct={after[1]})",
    }


def run_tc05(runtime: dict[str, Any], run_id: str) -> dict[str, Any]:
    """TC-05: Fencing Lease Contention on DynamoDB Reconciliation State table."""
    from botocore.exceptions import ClientError

    reconciler = runtime["reconciler"]
    state_table = runtime["state_table"]
    code = f"CHAOS-{run_id}-TC05"
    now = int(time.time())

    lease_a = reconciler.acquire(state_table, code, "worker-A", now, seconds=120)
    lease_b_blocked = reconciler.acquire(state_table, code, "worker-B", now + 10, seconds=120)
    lease_b_after_expiry = reconciler.acquire(state_table, code, "worker-B", now + 200, seconds=120)

    zombie_a_rejected = False
    if lease_a is not None:
        try:
            reconciler.fenced_update(state_table, code, lease_a, now + 205, digest="stale-digest")
        except ClientError as exc:
            zombie_a_rejected = exc.response["Error"]["Code"] == "ConditionalCheckFailedException"

    if lease_b_after_expiry is not None:
        reconciler.fenced_update(state_table, code, lease_b_after_expiry, now + 206, release=True)

    token_a = int(lease_a["fencing_token"]) if lease_a else -1
    token_b = int(lease_b_after_expiry["fencing_token"]) if lease_b_after_expiry else -1
    passed = (
        lease_a is not None
        and lease_b_blocked is None
        and lease_b_after_expiry is not None
        and token_b == token_a + 1
        and zombie_a_rejected
    )
    return {
        "id": "TC-05",
        "name": "Fencing Lease Contention & Monotonic Token Guard",
        "passed": passed,
        "detail": (
            f"token_a={token_a} worker_b_blocked={lease_b_blocked is None} "
            f"token_b={token_b} zombie_rejected={zombie_a_rejected}"
        ),
    }


def run_tc06(run_id: str) -> dict[str, Any]:
    """TC-06: Iceberg Small-Files Compaction (OPTIMIZE merges micro-files with zero row loss)."""
    table = f"iceberg.ghn_analytics.chaos_tc06_{run_id.lower()}"
    micro_commits = 8
    try:
        execute_sql(
            f"CREATE TABLE {table} (id integer, order_code varchar, payload varchar) "
            "WITH (format = 'PARQUET', format_version = 2)"
        )
        for i in range(1, micro_commits + 1):
            execute_sql(f"INSERT INTO {table} VALUES ({i}, 'COMPACT-{i:03d}', 'micro-file-{i}')")

        files_before = int(execute_sql(f'SELECT count(*) FROM iceberg.ghn_analytics."chaos_tc06_{run_id.lower()}$files"')[0][0])
        rows_before = int(execute_sql(f"SELECT count(*) FROM {table}")[0][0])

        execute_sql(f"ALTER TABLE {table} EXECUTE optimize")
        execute_sql(f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '7d')")

        files_after = int(execute_sql(f'SELECT count(*) FROM iceberg.ghn_analytics."chaos_tc06_{run_id.lower()}$files"')[0][0])
        rows_after = int(execute_sql(f"SELECT count(*) FROM {table}")[0][0])
    finally:
        with contextlib.suppress(Exception):
            execute_sql(f"DROP TABLE IF EXISTS {table}")

    # Also verify maintenance on the real Silver/Gold Iceberg tables succeeds cleanly.
    maint_report = run_lakehouse_local.maintain_tables(retention="7d")
    maint_ok = all(m["files_after"] <= m["files_before"] for m in maint_report.values())

    passed = (
        files_before == micro_commits
        and files_after == 1
        and rows_before == micro_commits
        and rows_after == micro_commits
        and maint_ok
    )
    return {
        "id": "TC-06",
        "name": "Iceberg Small-Files Compaction (OPTIMIZE BIN_PACK)",
        "passed": passed,
        "detail": (
            f"micro_files {files_before}->{files_after} rows={rows_before}->{rows_after} "
            f"silver_gold_maintained={maint_ok}"
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        default="2026-12-01",
        help="ISO created_date partition used for TC-01..TC-04 (default: 2026-12-01)",
    )
    parser.add_argument(
        "--tc01-count",
        type=int,
        default=8,
        help="number of multi-flow chaos orders to inject in TC-01 (default: 8)",
    )
    parser.add_argument(
        "--cases",
        nargs="+",
        choices=ALL_CASES,
        default=list(ALL_CASES),
        help="subset of test cases to run (default: all 6)",
    )
    parser.add_argument("--report-json", type=Path, help="optional path to write JSON test report")
    args = parser.parse_args()

    if args.tc01_count < 4:
        parser.error("--tc01-count must be at least 4 to cover all 4 order lifecycle flows")

    cfg = _configure_local_env()
    # Ensure local Iceberg tables exist before running chaos scenarios.
    init_res = subprocess.run(
        [sys.executable, str(SCRIPTS_DIR / "init_lakehouse_local.py")],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if init_res.returncode != 0:
        print(init_res.stdout, end="")
        print(init_res.stderr, end="", file=sys.stderr)
        return init_res.returncode

    runtime = _make_runtime(cfg)
    run_id = uuid.uuid4().hex[:6].upper()
    selected = set(args.cases)
    results: list[dict[str, Any]] = []

    print(f"=== Member 5 Chaos Test Suite (run_id={run_id}, date={args.date}) ===", flush=True)
    runners: list[tuple[str, Any]] = [
        ("TC-01", lambda: run_tc01(runtime, cfg, run_id, args.date, args.tc01_count)),
        ("TC-02", lambda: run_tc02(runtime, run_id, args.date)),
        ("TC-03", lambda: run_tc03(runtime, run_id, args.date)),
        ("TC-04", lambda: run_tc04(args.date)),
        ("TC-05", lambda: run_tc05(runtime, run_id)),
        ("TC-06", lambda: run_tc06(run_id)),
    ]
    for case_id, fn in runners:
        if case_id not in selected:
            continue
        t0 = time.monotonic()
        print(f"[RUN]  {case_id}...", flush=True)
        res_item = fn()
        elapsed = time.monotonic() - t0
        results.append(res_item)
        tag = "PASS" if res_item["passed"] else "FAIL"
        print(f"[{tag}] {case_id} ({elapsed:.1f}s): {res_item['detail']}", flush=True)

    print("\n=== Chaos Test Summary ===")
    passed_count = 0
    for item in results:
        tag = "PASS" if item["passed"] else "FAIL"
        if item["passed"]:
            passed_count += 1
        print(f"[{tag}] {item['id']} ({item['name']}): {item['detail']}")

    total = len(results)
    print(f"\nResult: {passed_count}/{total} PASSED")

    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "date": args.date,
                    "generated_at": datetime.now(UTC).isoformat(),
                    "passed": passed_count,
                    "total": total,
                    "results": results,
                },
                ensure_ascii=False,
                indent=2,
                default=str,
            ),
            encoding="utf-8",
        )
        print(f"Report written to {args.report_json}")

    return 0 if passed_count == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
