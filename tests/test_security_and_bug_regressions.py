"""Regression tests for security hardening and pipeline bug fixes."""
from __future__ import annotations

import importlib.util
import io
import json
import os
import re
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
for extra in (str(ROOT / "src"), str(ROOT / "scripts"), str(ROOT / "cdk")):
    if extra not in sys.path:
        sys.path.insert(0, extra)


def _load_isolated(name: str, path: Path) -> Any:
    parent = str(path.parent)
    added = False
    if parent not in sys.path:
        sys.path.insert(0, parent)
        added = True
    try:
        spec = importlib.util.spec_from_file_location(name, str(path))
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if added and parent in sys.path:
            sys.path.remove(parent)


def test_docker_compose_ports_bound_to_loopback() -> None:
    """CRITICAL-01: LocalStack (docker.sock), Trino, MinIO, Iceberg REST must bind 127.0.0.1."""
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    port_mappings = re.findall(r'^\s*-\s*"([^"]+:\d+)"', compose, flags=re.MULTILINE)
    assert len(port_mappings) >= 5
    for mapping in port_mappings:
        assert mapping.startswith("127.0.0.1:"), f"Unprotected non-loopback port mapping: {mapping}"


def test_order_code_rejects_path_traversal_crlf_and_spaces() -> None:
    """HIGH-02: Prevent S3 prefix traversal, CRLF log forgery, and SQS FIFO MessageGroupId crash."""
    ingestor_dir = str(ROOT / "src" / "lambda" / "ingestor")
    added = False
    if ingestor_dir not in sys.path:
        sys.path.insert(0, ingestor_dir)
        added = True
    try:
        wh = _load_isolated("_sec_wh", ROOT / "src" / "lambda" / "ingestor" / "webhook_handler.py")
        norm = _load_isolated("_sec_norm", ROOT / "src" / "lambda" / "ingestor" / "normaliser.py")

        malicious_codes = (
            "../../master_data/poison",
            "..",
            ".hidden",
            "GHN/123",
            "GHN\\123",
            "GHN 123",
            "GHN123\r\nresult=200",
            "",
            "A" * 65,
        )
        for bad in malicious_codes:
            with pytest.raises(ValueError):
                norm.validate_order_code(bad)
            with pytest.raises(ValueError):
                wh.parse_webhook_payload(
                    {
                        "OrderCode": bad,
                        "Status": "delivering",
                        "CreatedDate": "2026-12-01T08:00:00Z",
                    }
                )

        assert norm.validate_order_code("GHN-TEST_2026.01") == "GHN-TEST_2026.01"
    finally:
        if added and ingestor_dir in sys.path:
            sys.path.remove(ingestor_dir)


def test_webhook_secrets_manager_ttl_cache_prevents_auth_spam() -> None:
    """HIGH-04: Repeated webhook requests must reuse cached Secrets Manager secret within TTL."""
    ingestor_dir = str(ROOT / "src" / "lambda" / "ingestor")
    added = False
    if ingestor_dir not in sys.path:
        sys.path.insert(0, ingestor_dir)
        added = True
    try:
        wh = _load_isolated("_sec_wh_cache", ROOT / "src" / "lambda" / "ingestor" / "webhook_handler.py")
        calls = 0

        class FakeSecretsManager:
            def get_secret_value(self, *, SecretId: str) -> dict[str, str]:
                nonlocal calls
                calls += 1
                return {"SecretString": json.dumps({"token": "super-secret-shared-token"})}

        wh._clients["secretsmanager"] = FakeSecretsManager()
        wh._secret_cache.clear()
        saved_env = os.environ.copy()
        try:
            os.environ["GHN_WEBHOOK_AUTH_MODE"] = "shared_token"
            os.environ.pop("GHN_CALLBACK_SHARED_TOKEN", None)
            os.environ["GHN_WEBHOOK_SECRET_ARN"] = "arn:aws:secretsmanager:ap-southeast-1:111:secret:wh"

            for _ in range(15):
                assert wh._authorized({"x-ghn-webhook-token": "wrong-attacker-token"}, b"{}") == (True, False)
            assert wh._authorized({"x-ghn-webhook-token": "super-secret-shared-token"}, b"{}") == (True, True)
            assert calls == 1
        finally:
            os.environ.clear()
            os.environ.update(saved_env)
    finally:
        if added and ingestor_dir in sys.path:
            sys.path.remove(ingestor_dir)


def test_local_webhook_log_sanitizer_blocks_crlf_injection() -> None:
    """MEDIUM-05: Control characters in untrusted webhook fields must never forge log lines."""
    import serve_webhook_local

    forged = "ORD-1\r\ntime=2026-12-09T00:00:00Z order_code=FAKE type=create result=200\x00"
    cleaned = serve_webhook_local._safe_log_token(forged)
    assert "\r" not in cleaned
    assert "\n" not in cleaned
    assert "\x00" not in cleaned
    assert len(cleaned) <= 64


def test_watchlist_closes_terminal_orders_and_sets_ttl() -> None:
    """BUG-02: Terminal webhook events must mark Watchlist terminal=True with bounded TTL."""
    wl = _load_isolated("_sec_watchlist", ROOT / "src" / "lambda" / "ingestor" / "watchlist.py")
    updates: list[dict[str, Any]] = []

    class FakeWatchTable:
        def update_item(self, **kwargs: Any) -> None:
            updates.append(kwargs)

    saved_table_env = os.environ.get("ORDER_WATCHLIST_TABLE")
    try:
        os.environ["ORDER_WATCHLIST_TABLE"] = "watch-test"
        with patch.object(wl, "_watchlist_table", return_value=FakeWatchTable()):
            wl.register_order("ORD-OPEN-1", status="delivering")
            wl.register_order("ORD-DONE-1", status="delivered")

        assert len(updates) == 2
        open_vals = updates[0]["ExpressionAttributeValues"]
        assert open_vals[":false"] is False
        assert isinstance(open_vals[":ttl"], int) and open_vals[":ttl"] > 0

        done_vals = updates[1]["ExpressionAttributeValues"]
        assert done_vals[":true"] is True
        assert done_vals[":status"] == "delivered"
        assert isinstance(done_vals[":ttl"], int) and done_vals[":ttl"] < open_vals[":ttl"]
    finally:
        if saved_table_env is None:
            os.environ.pop("ORDER_WATCHLIST_TABLE", None)
        else:
            os.environ["ORDER_WATCHLIST_TABLE"] = saved_table_env


def test_redact_staging_and_replay_dlq_preview_masking() -> None:
    """HIGH-03: Right-to-be-Forgotten scrubs bronze_staging and DLQ dry-run masks PII."""
    import redact_order
    import replay_dlq

    executed: list[str] = []

    def fake_exec(sql: str, session_properties: dict[str, str] | None = None) -> list[list[str]]:
        executed.append(sql)
        return []

    with patch.object(redact_order, "execute_sql", side_effect=fake_exec):
        outcomes = redact_order.redact_staging_and_refresh_masked(
            "ORD-PII-1",
            "iceberg.bronze_staging.normalized_orders",
            "iceberg.ghn_analytics.orders",
            created_date="2026-12-01",
        )

    assert outcomes["staging"] == "redacted"
    assert any("UPDATE iceberg.bronze_staging.normalized_orders" in s for s in executed)
    assert any("expire_snapshots" in s for s in executed)

    preview = replay_dlq._sanitize_order_preview(
        {
            "order_code": "ORD-PII-1",
            "status": "delivering",
            "to_name": "Nguyen Van Secret",
            "to_phone": "0901234567",
            "to_address": "123 Private St",
            "ShipperPhone": "0988776655",
        }
    )
    dumped = json.dumps(preview)
    assert "0901234567" not in dumped
    assert "0988776655" not in dumped
    assert "Nguyen Van Secret" not in dumped
    assert "123 Private St" not in dumped
    assert preview["order_code"] == "ORD-PII-1"
    assert preview["to_phone"] == "[MASKED]"


def test_clock_skew_never_produces_negative_lead_time() -> None:
    """BUG-05: Clock-skewed delivered_at < created_at must not yield negative lead_time_hours."""
    import project_bronze_to_staging

    proc_dir = str(ROOT / "src" / "lambda" / "processor")
    added = False
    if proc_dir not in sys.path:
        sys.path.insert(0, proc_dir)
        added = True
    try:
        tf = _load_isolated("_sec_tf", ROOT / "src" / "lambda" / "processor" / "transformer.py")
        bp = _load_isolated("_sec_bp", ROOT / "src" / "lambda" / "processor" / "bronze_projector.py")

        skewed = {
            "order_code": "ORD-SKEW-1",
            "status": "delivered",
            "created_at": "2026-12-01T10:00:00Z",
            "delivered_at": "2026-12-01T08:30:00Z",
            "updated_at": "2026-12-01T08:30:00Z",
        }
        assert tf.transform_order(skewed)["lead_time_hours"] is None

        staged = project_bronze_to_staging.project_record(
            skewed,
            event_id="evt-skew-1",
            source="ghn_webhook",
            ingest_time="2026-12-01T10:05:00Z",
            raw_uri="s3://bronze/raw/evt-skew-1.json",
            raw_sha256="abc",
        )
        assert staged["lead_time_hours"] is None

        sql_tuple = bp.build_staging_values_sql(
            skewed,
            raw_uri="s3://raw/evt-skew-1.json",
            raw_bytes=b"{}",
            source="ghn_webhook",
            ingested_at="2026-12-01T10:05:00Z",
        )
        assert "-1.5" not in sql_tuple
    finally:
        if added and proc_dir in sys.path:
            sys.path.remove(proc_dir)


def test_bronze_projector_bootstraps_all_tables_validates_date_and_times_out() -> None:
    """BUG-01 & BUG-03: BronzeProjector bootstraps all tables/views, validates day, and bounds wait."""
    proc_dir = str(ROOT / "src" / "lambda" / "processor")
    added = False
    if proc_dir not in sys.path:
        sys.path.insert(0, proc_dir)
        added = True
    try:
        bp = _load_isolated("_sec_bp_boot", ROOT / "src" / "lambda" / "processor" / "bronze_projector.py")

        with pytest.raises(ValueError):
            bp._validate_iso_day("../../reconciliation")
        with pytest.raises(ValueError):
            bp._validate_iso_day("2026-12-01; DROP TABLE orders")
        assert bp._validate_iso_day("2026-12-09") == "2026-12-09"

        queries: list[str] = []

        class FakeAthena:
            def __init__(self, state: str = "SUCCEEDED") -> None:
                self.state = state

            def start_query_execution(self, **kwargs: Any) -> dict[str, str]:
                queries.append(str(kwargs["QueryString"]))
                return {"QueryExecutionId": f"q-{len(queries)}"}

            def get_query_execution(self, **kwargs: Any) -> dict[str, Any]:
                return {"QueryExecution": {"Status": {"State": self.state}}}

        bp._bootstrapped_buckets.clear()
        athena = FakeAthena("SUCCEEDED")
        bp._ensure_staging_table(athena, "curated-test-bkt", "ghn-analytics")
        joined = "\n".join(queries)
        for expected in (
            "bronze_staging.normalized_orders",
            "ghn_analytics.order_events",
            "ghn_analytics.orders",
            "ghn_analytics.delivery_kpis",
            "ghn_analytics.dim_shops",
            "ghn_analytics.dim_provinces",
            "ghn_analytics.dim_services",
            "ghn_analytics.shop_daily_kpis",
            "ghn_analytics.route_kpis",
            "ghn_analytics.orders_masked",
        ):
            assert expected in joined

        count_first = len(queries)
        bp._ensure_staging_table(athena, "curated-test-bkt", "ghn-analytics")
        assert len(queries) == count_first  # cached on warm container

        stuck_athena = FakeAthena("QUEUED")
        with patch.object(bp.time, "sleep", return_value=None), pytest.raises(TimeoutError):
            bp._run_athena_query(stuck_athena, "SELECT 1", "ghn-analytics", max_wait_seconds=0.0)
    finally:
        if added and proc_dir in sys.path:
            sys.path.remove(proc_dir)


def test_trino_client_retries_transient_initializing_error() -> None:
    """BUG-04: Trino client must retry 'Trino server is still initializing' during cold start."""
    from shared import trino_client

    responses = [
        json.dumps({"error": {"message": "Trino server is still initializing"}}).encode(),
        json.dumps({"error": {"message": "SERVER_STARTING_UP"}}).encode(),
        json.dumps({"data": [[42]]}).encode(),
    ]
    idx = 0

    class FakeHTTPResponse(io.BytesIO):
        def __enter__(self) -> FakeHTTPResponse:
            return self

        def __exit__(self, *_args: object) -> None:
            self.close()

    def fake_urlopen(_req: object, timeout: int = 60) -> FakeHTTPResponse:
        nonlocal idx
        payload = responses[idx]
        idx += 1
        return FakeHTTPResponse(payload)

    with (
        patch.object(trino_client, "urlopen", side_effect=fake_urlopen),
        patch.object(trino_client.time, "sleep", return_value=None),
    ):
        rows = trino_client.execute_sql("SELECT 42", session_properties={"query_max_run_time": "1m"})

    assert rows == [[42]]
    assert idx == 3


def test_analytics_stack_sql_loader_injects_partition_pruning() -> None:
    """BUG-03: Hourly AWS Athena queries must prune partitions with a rolling date window."""
    import shutil

    if shutil.which("node") is None:
        pytest.skip("Node.js is required for AWS CDK jsii")

    from stacks.analytics_stack import _load_athena_sql

    for filename in (
        "02_merge_order_events.sql",
        "03_merge_orders.sql",
        "07_refresh_gold_kpis.sql",
        "09_refresh_shop_daily_kpis.sql",
        "10_refresh_route_kpis.sql",
    ):
        sql = _load_athena_sql(filename)
        assert "iceberg." not in sql
        assert "current_date - INTERVAL '14' DAY" in sql, f"Missing partition pruning in {filename}"


def test_bronze_warehouse_layout_and_raw_uri_last_column() -> None:
    """Bronze JSON & ghn_events live in warehouse/bronze_staging with raw_uri as last column."""
    bronze_mod = _load_isolated("_bronze_layout", ROOT / "src" / "lambda" / "processor" / "bronze.py")
    put_calls: list[dict[str, Any]] = []
    sql_calls: list[str] = []

    class FakeS3:
        def put_object(self, **kwargs: Any) -> None:
            put_calls.append(kwargs)

    def fake_exec(sql: str) -> list[list[str]]:
        sql_calls.append(sql)
        if sql.startswith("SHOW CREATE TABLE"):
            return [["CREATE TABLE iceberg.bronze_staging.ghn_events (...) LOCATION 's3://warehouse/bronze_staging/ghn_events'"]]
        return []

    bronze_mod.prepare_table.cache_clear()
    with (
        patch.object(bronze_mod, "minio_client", return_value=FakeS3()),
        patch.object(bronze_mod, "execute_sql", side_effect=fake_exec),
    ):
        bronze_mod.write_order(
            "warehouse",
            {
                "order_code": "ORD-WH-01",
                "status": "delivered",
                "created_at": "2026-12-01T08:00:00Z",
                "updated_at": "2026-12-01T10:00:00Z",
            },
            {
                "messageId": "msg-wh-01",
                "messageAttributes": {
                    "source": {"stringValue": "ghn_webhook"},
                    "ingest_time": {"stringValue": "2026-12-01T10:00:05Z"},
                },
            },
        )

    assert len(put_calls) == 1
    assert put_calls[0]["Bucket"] == "warehouse"
    assert str(put_calls[0]["Key"]).startswith("bronze_staging/raw/")
    assert str(put_calls[0]["Key"]).endswith(".json")

    create_stmt = next(s for s in sql_calls if "CREATE TABLE IF NOT EXISTS iceberg.bronze_staging.ghn_events" in s)
    assert "s3://warehouse/bronze_staging/ghn_events" in create_stmt
    assert re.search(r"raw_sha256\s+varchar,\s*raw_uri\s+varchar\s*\)", create_stmt)

    merge_stmt = next(s for s in sql_calls if "MERGE INTO iceberg.bronze_staging.ghn_events" in s)
    assert f"s3://warehouse/{put_calls[0]['Key']}" in merge_stmt
    assert "raw_sha256, raw_uri)" in merge_stmt


def test_silver_merge_sql_preserves_raw_uri_lineage() -> None:
    """Silver order_events and orders MERGE statements must carry raw_uri from bronze_staging."""
    import run_lakehouse_local

    sql_02 = (ROOT / "sql" / "02_merge_order_events.sql").read_text(encoding="utf-8")
    sql_03 = (ROOT / "sql" / "03_merge_orders.sql").read_text(encoding="utf-8")
    assert "source.raw_uri" in sql_02
    assert "COALESCE(source.raw_uri, target.raw_uri)" in sql_03
    assert "source.raw_uri" in sql_03

    executed: list[str] = []
    with patch.object(run_lakehouse_local, "execute_sql", side_effect=lambda s: (executed.append(s), [])[1]):
        run_lakehouse_local.silver_order_events("2026-12-01")
        run_lakehouse_local.silver_orders("2026-12-01")

    assert "min(raw_uri) AS raw_uri" in executed[0]
    assert "source.raw_uri" in executed[0]
    assert "raw_uri = COALESCE(source.raw_uri, target.raw_uri)" in executed[1]
    assert re.search(r"source\.raw_uri\s*\)", executed[1])


def test_bronze_quarantine_gate_catches_type_range_and_status_errors() -> None:
    """Bronze DQ gate isolates bad types, out-of-range numbers, and unknown statuses into quarantine_records."""
    import project_bronze_to_staging

    proc_dir = str(ROOT / "src" / "lambda" / "processor")
    added = False
    if proc_dir not in sys.path:
        sys.path.insert(0, proc_dir)
        added = True
    try:
        bp = _load_isolated("_sec_bp_dq", ROOT / "src" / "lambda" / "processor" / "bronze_projector.py")

        valid_order = {
            "order_code": "ORD-CLEAN-01",
            "status": "delivered",
            "created_at": "2026-12-01T08:00:00Z",
            "updated_at": "2026-12-01T12:00:00Z",
            "delivered_at": "2026-12-01T12:00:00Z",
            "weight": 1500,
            "cod_amount": 250000,
        }
        assert project_bronze_to_staging.validate_bronze_record(valid_order) == []
        assert bp.validate_bronze_record(valid_order) == []

        # Clock skew alone (delivered_at < created_at) must remain valid (clamped to NULL lead_time)
        clock_skewed = {**valid_order, "delivered_at": "2026-12-01T07:30:00Z"}
        assert project_bronze_to_staging.validate_bronze_record(clock_skewed) == []
        assert bp.validate_bronze_record(clock_skewed) == []

        bad_cases = [
            ({**valid_order, "weight": "abc"}, "INVALID_DATA_TYPE"),
            ({**valid_order, "to_province_id": "not-an-int"}, "INVALID_DATA_TYPE"),
            ({**valid_order, "cod_amount": -5000}, "OUT_OF_RANGE"),
            ({**valid_order, "weight": 5_000_000}, "OUT_OF_RANGE"),
            ({**valid_order, "lead_time_hours": 900}, "OUT_OF_RANGE"),
            ({**valid_order, "status": "teleported_to_mars"}, "UNKNOWN_STATUS"),
            ({"order_code": "", "status": "delivered", "created_at": "2026-12-01T08:00:00Z"}, "MISSING_REQUIRED_FIELD"),
        ]
        for bad_order, expected_rule in bad_cases:
            local_v = project_bronze_to_staging.validate_bronze_record(bad_order)
            aws_v = bp.validate_bronze_record(bad_order)
            assert any(code == expected_rule for code, _ in local_v), f"Local missed {expected_rule} on {bad_order}"
            assert any(code == expected_rule for code, _ in aws_v), f"AWS missed {expected_rule} on {bad_order}"

        q_tuple = bp.build_quarantine_values_sql(
            {**valid_order, "weight": "abc", "cod_amount": -10},
            violations=bp.validate_bronze_record({**valid_order, "weight": "abc", "cod_amount": -10}),
            raw_uri="s3://warehouse/bronze_staging/raw/bad-1.json",
            raw_bytes=b'{"order_code":"ORD-CLEAN-01"}',
            source="ghn_webhook",
            ingested_at="2026-12-01T12:05:00Z",
        )
        assert "INVALID_DATA_TYPE,OUT_OF_RANGE" in q_tuple
        assert q_tuple.endswith("'s3://warehouse/bronze_staging/raw/bad-1.json')")
    finally:
        if added and proc_dir in sys.path:
            sys.path.remove(proc_dir)
