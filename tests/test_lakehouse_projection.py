"""Unit tests for Phase 4 Bronze-to-staging projection and SQL contracts."""
from __future__ import annotations

import re
import sys
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import generate_realistic_dataset  # noqa: E402
import init_lakehouse_local  # noqa: E402
import redact_order  # noqa: E402
import run_lakehouse_local  # noqa: E402
import simulate_webhook  # noqa: E402
import sync_dimensions  # noqa: E402
from demo_lakehouse_dataset import build_demo_events  # noqa: E402
from project_bronze_to_staging import project_record  # noqa: E402


def test_project_record_computes_attempt_and_lead_time() -> None:
    order = {
        "order_code": "ORD-RETRY-01",
        "status": "delivered",
        "created_at": "2026-12-01T08:00:00Z",
        "updated_at": "2026-12-01T14:30:00Z",
        "delivered_at": "2026-12-01T14:30:00Z",
        "weight": "1200",
        "cod_amount": 0,
        "to_province_id": 0,
        "log": [
            {"status": "ready_to_pick", "updated_date": "2026-12-01T08:00:00Z"},
            {"status": "delivering", "updated_date": "2026-12-01T10:00:00Z"},
            {"status": "delivery_fail", "updated_date": "2026-12-01T11:00:00Z"},
            {"status": "delivering", "updated_date": "2026-12-01T13:00:00Z"},
            {"status": "delivered", "updated_date": "2026-12-01T14:30:00Z"},
        ],
    }
    staged = project_record(
        order,
        event_id="evt-1",
        source="ghn_webhook",
        ingest_time="2026-12-02 01:00:00 UTC",
        raw_uri="s3://warehouse/bronze_staging/raw/evt-1.json",
        raw_sha256="abc123",
    )
    assert staged["created_date"] == "2026-12-01"
    assert staged["delivery_attempt"] == 2
    assert staged["phase_rank"] == 100
    assert staged["lead_time_hours"] == Decimal("6.5")
    assert staged["weight"] == Decimal("1200")
    assert staged["cod_amount"] == Decimal("0")
    assert staged["to_province_id"] == 0
    assert staged["to_name"] is None
    assert staged["ingest_time"] == "2026-12-02T01:00:00+00:00"


def test_terminal_status_sql_excludes_retryable_failures() -> None:
    terminal_sql = (ROOT / 'sql' / '03_merge_orders.sql').read_text(encoding='utf-8')
    for retryable in ("'failed'", "'delivery_fail'", "'return_fail'", "'returning'"):
        assert retryable not in terminal_sql
    for terminal in ("'delivered'", "'returned'", "'cancel'", "'cancelled'", "'exception'", "'lost'", "'damage'", "'scrap'"):
        assert terminal in terminal_sql


def test_silver_merge_sql_uses_qualified_staging_table() -> None:
    for filename in ("02_merge_order_events.sql", "03_merge_orders.sql"):
        sql = (ROOT / "sql" / filename).read_text(encoding="utf-8")
        assert "iceberg.bronze_staging.normalized_orders" in sql
        assert re.search(r"(?<!\.)\bbronze_staging\b(?!\.)", sql) is None


def test_gold_kpi_sql_has_full_metrics_and_no_pii() -> None:
    sql = (ROOT / "sql" / "07_refresh_gold_kpis.sql").read_text(encoding="utf-8")
    assert "MERGE INTO iceberg.ghn_analytics.delivery_kpis" in sql
    for metric in (
        "first_attempt_delivered",
        "first_attempt_completed",
        "mature_cohort_orders",
        "fadr_pct",
        "return_rate_pct",
        "avg_lead_time_hours",
        "total_cod_amount",
        "total_shipping_fee",
    ):
        assert metric in sql
    for pii_col in ("to_name", "to_phone", "to_address"):
        assert pii_col not in sql


def test_maintain_tables_runs_optimize_and_expire_snapshots() -> None:
    executed: list[str] = []

    def fake_execute(sql: str) -> list[list[int]]:
        executed.append(sql)
        if "$files" in sql or "$snapshots" in sql:
            return [[2]]
        return []

    with patch.object(run_lakehouse_local, "execute_sql", side_effect=fake_execute):
        report = run_lakehouse_local.maintain_tables("7d")

    assert set(report) == set(run_lakehouse_local.MAINTENANCE_TABLES)
    assert any("EXECUTE optimize" in stmt for stmt in executed)
    assert any("EXECUTE expire_snapshots(retention_threshold => '7d')" in stmt for stmt in executed)

    with pytest.raises(ValueError):
        run_lakehouse_local.maintain_tables("7d; DROP TABLE x")


def test_demo_lakehouse_dataset_covers_all_lifecycle_flows() -> None:
    events = build_demo_events("2026-11-30", count=12)
    order_codes = {order["order_code"] for _, order in events}
    statuses = {order["status"] for _, order in events}
    assert len(order_codes) == 12
    assert len(events) == 16  # 12 base + 4 extra retry/stale events for the 2 retry_delivery orders
    assert {"delivered", "delivery_fail", "returned", "cancel", "delivering"}.issubset(statuses)


def test_init_lakehouse_evolves_missing_orders_redaction_columns() -> None:
    import os

    executed: list[str] = []
    bronze_bucket = os.environ.get("MINIO_BRONZE_BUCKET", "warehouse")

    def fake_execute(sql: str) -> list[list[str]]:
        executed.append(sql)
        if sql == "DESCRIBE iceberg.bronze_staging.normalized_orders":
            return [["event_id"], ["order_code"]]
        if sql == "DESCRIBE iceberg.ghn_analytics.delivery_kpis":
            return [["created_date"], ["total_orders"]]
        if sql == "DESCRIBE iceberg.ghn_analytics.order_events":
            return [["order_code"], ["status"]]
        if sql == "DESCRIBE iceberg.ghn_analytics.orders":
            return [["order_code"], ["status"]]
        if sql.startswith("SHOW CREATE TABLE"):
            return [[f"CREATE TABLE ... LOCATION 's3://{bronze_bucket}/bronze_staging/ghn_events'"]]
        if sql.startswith("SHOW TABLES"):
            return [["orders"]]
        return []

    sys.path.insert(0, str(ROOT / "src" / "lambda" / "processor"))
    import bronze

    bronze.prepare_table.cache_clear()
    with (
        patch.object(init_lakehouse_local, "execute_sql", side_effect=fake_execute),
        patch.object(bronze, "execute_sql", side_effect=fake_execute),
    ):
        assert init_lakehouse_local.main(["--env", "local"]) == 0

    assert any("ALTER TABLE iceberg.ghn_analytics.order_events ADD COLUMN raw_uri varchar" in s for s in executed)
    assert any("ALTER TABLE iceberg.ghn_analytics.orders ADD COLUMN raw_uri varchar" in s for s in executed)
    assert any("ALTER TABLE iceberg.ghn_analytics.orders ADD COLUMN is_redacted boolean" in s for s in executed)
    assert any("ALTER TABLE iceberg.ghn_analytics.orders ADD COLUMN redacted_at timestamp(6) with time zone" in s for s in executed)
    for table in ("iceberg.bronze_staging.normalized_orders", "iceberg.ghn_analytics.orders"):
        for col in ("shop_id varchar", "from_province_id integer", "service_type_id integer", "payment_type_id integer"):
            assert any(f"ALTER TABLE {table} ADD COLUMN {col}" in s for s in executed)


def test_redact_iceberg_filters_by_created_date_and_is_idempotent() -> None:
    executed: list[str] = []

    def fake_execute(sql: str) -> list[list[object]]:
        executed.append(sql)
        if sql.startswith("SELECT is_redacted"):
            return [[False]]
        return []

    with patch.object(redact_order, "execute_sql", side_effect=fake_execute):
        result = redact_order.redact_iceberg(
            "ORD-1",
            "iceberg.ghn_analytics.orders",
            "2026-12-05T12:00:00+00:00",
            apply=True,
            created_date="2026-12-01",
        )

    assert result == "redacted"
    assert any("CAST(created_date AS varchar) = '2026-12-01'" in s for s in executed)
    assert any(s.startswith("UPDATE iceberg.ghn_analytics.orders") for s in executed)


def test_silver_orders_merge_fences_redacted_rows() -> None:
    sql_03 = (ROOT / "sql" / "03_merge_orders.sql").read_text(encoding="utf-8")
    assert "COALESCE(target.is_redacted, false) = false" in sql_03
    with patch.object(run_lakehouse_local, "execute_sql") as execute:
        run_lakehouse_local.silver_orders("2026-12-01")
    sql = execute.call_args.args[0]
    assert "COALESCE(target.is_redacted, false) = false" in sql
    assert "WHERE created_date = DATE '2026-12-01'" in sql


def test_aws_and_local_ddl_column_parity() -> None:
    """Ensure sql/01 (AWS Athena) and sql/06 (Local Trino) define identical table columns."""

    def extract_tables(sql_text: str) -> dict[str, list[str]]:
        tables: dict[str, list[str]] = {}
        pattern = re.compile(
            r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(?:iceberg\.)?([a-z0-9_]+\.[a-z0-9_]+)\s*\((.*?)\n\)\s*(?:PARTITIONED|LOCATION|WITH|TBLPROPERTIES)",
            re.IGNORECASE | re.DOTALL,
        )
        for match in pattern.finditer(sql_text):
            tname = match.group(1).lower()
            cols = [
                line.strip().split()[0].lower()
                for line in match.group(2).splitlines()
                if line.strip() and not line.strip().startswith("--")
            ]
            tables[tname] = cols
        return tables

    aws_tables = extract_tables((ROOT / "sql" / "01_create_iceberg_tables.sql").read_text(encoding="utf-8"))
    local_tables = extract_tables((ROOT / "sql" / "06_create_local_lakehouse.sql").read_text(encoding="utf-8"))
    assert set(aws_tables) == {
        "bronze_staging.normalized_orders",
        "bronze_staging.quarantine_records",
        "ghn_analytics.order_events",
        "ghn_analytics.orders",
        "ghn_analytics.delivery_kpis",
        "ghn_analytics.dim_shops",
        "ghn_analytics.dim_provinces",
        "ghn_analytics.dim_services",
        "ghn_analytics.shop_daily_kpis",
        "ghn_analytics.route_kpis",
    }
    assert aws_tables == local_tables
    for sql_file, expected_last in (
        ("01_create_iceberg_tables.sql", "raw_uri string"),
        ("06_create_local_lakehouse.sql", "raw_uri varchar"),
    ):
        text = (ROOT / "sql" / sql_file).read_text(encoding="utf-8")
        for table in ("quarantine_records", "order_events", "orders"):
            block = re.search(rf"\.{table}\s*\((.*?)\n\)", text, re.DOTALL)
            assert block is not None
            assert block.group(1).strip().splitlines()[-1].strip().lower() == expected_last


def test_bronze_projector_builds_valid_sql_tuple() -> None:
    proc_dir = str(ROOT / "src" / "lambda" / "processor")
    added = False
    if proc_dir not in sys.path:
        sys.path.append(proc_dir)
        added = True
    try:
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "_test_bronze_projector",
            ROOT / "src" / "lambda" / "processor" / "bronze_projector.py",
        )
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        sql_tuple = mod.build_staging_values_sql(
            {
                "order_code": "ORD-AWS-1",
                "status": "delivered",
                "created_at": "2026-12-01T08:00:00Z",
                "updated_at": "2026-12-01T12:00:00Z",
                "delivered_at": "2026-12-01T12:00:00Z",
                "weight": 500,
                "cod_amount": 100000,
            },
            raw_uri="s3://raw-bucket/raw/webhook/2026-12-01/ORD-AWS-1.json",
            raw_bytes=b'{"order_code":"ORD-AWS-1"}',
            source="ghn_webhook",
            ingested_at="2026-12-01T12:00:05Z",
        )
        assert "'ORD-AWS-1'" in sql_tuple
        assert "DATE '2026-12-01'" in sql_tuple
        assert "4.0" in sql_tuple  # lead_time_hours = 4h
    finally:
        if added and proc_dir in sys.path:
            sys.path.remove(proc_dir)


def test_masked_view_handles_empty_strings_and_variable_phone_lengths() -> None:
    masked_sql = (ROOT / "sql" / "05_create_masked_views.sql").read_text(encoding="utf-8")
    assert "TRIM(to_name) = ''" in masked_sql
    assert "TRIM(to_phone) = ''" in masked_sql
    assert "LENGTH(TRIM(to_phone)) - 1" in masked_sql
    for col in ("shop_id", "from_province_id", "service_type_id", "payment_type_id"):
        assert col in masked_sql


def test_multi_shop_and_route_fields_propagate_end_to_end() -> None:
    import importlib.util

    ingestor_dir = str(ROOT / "src" / "lambda" / "ingestor")
    proc_dir = str(ROOT / "src" / "lambda" / "processor")
    added_paths: list[str] = []
    for d in (ingestor_dir, proc_dir):
        if d not in sys.path:
            sys.path.append(d)
            added_paths.append(d)
    try:
        wh_spec = importlib.util.spec_from_file_location(
            "_test_webhook_handler",
            ROOT / "src" / "lambda" / "ingestor" / "webhook_handler.py",
        )
        assert wh_spec is not None and wh_spec.loader is not None
        wh_mod = importlib.util.module_from_spec(wh_spec)
        wh_spec.loader.exec_module(wh_mod)

        tf_spec = importlib.util.spec_from_file_location(
            "_test_transformer",
            ROOT / "src" / "lambda" / "processor" / "transformer.py",
        )
        assert tf_spec is not None and tf_spec.loader is not None
        tf_mod = importlib.util.module_from_spec(tf_spec)
        tf_spec.loader.exec_module(tf_mod)

        bp_spec = importlib.util.spec_from_file_location(
            "_test_bronze_projector_ms",
            ROOT / "src" / "lambda" / "processor" / "bronze_projector.py",
        )
        assert bp_spec is not None and bp_spec.loader is not None
        bp_mod = importlib.util.module_from_spec(bp_spec)
        bp_spec.loader.exec_module(bp_mod)

        normalized = wh_mod.parse_webhook_payload(
            {
                "OrderCode": "ORD-SHOP-01",
                "ShopID": "SHOP-HCM-01",
                "Status": "delivered",
                "CreatedDate": "2026-12-01T08:00:00Z",
                "Time": "2026-12-01T14:00:00Z",
                "FinishDate": "2026-12-01T14:00:00Z",
                "FromProvinceID": 202,
                "ToProvinceID": 201,
                "ToDistrictID": 1442,
                "ServiceTypeID": 2,
                "PaymentTypeID": 1,
                "Weight": 800,
                "TotalFee": 32000,
                "CODAmount": 450000,
            }
        )
        assert normalized["shop_id"] == "SHOP-HCM-01"
        assert normalized["from_province_id"] == 202
        assert normalized["to_province_id"] == 201
        assert normalized["service_type_id"] == 2
        assert normalized["payment_type_id"] == 1

        ddb_item = tf_mod.transform_order(normalized)
        assert ddb_item["shop_id"] == "SHOP-HCM-01"
        assert ddb_item["from_province_id"] == Decimal("202")
        assert ddb_item["service_type_id"] == Decimal("2")
        assert ddb_item["payment_type_id"] == Decimal("1")

        staged = project_record(
            normalized,
            event_id="evt-ms-1",
            source="ghn_webhook",
            ingest_time="2026-12-01T14:01:00Z",
            raw_uri="s3://warehouse/bronze_staging/raw/evt-ms-1.json",
            raw_sha256="deadbeef",
        )
        assert staged["shop_id"] == "SHOP-HCM-01"
        assert staged["from_province_id"] == 202
        assert staged["service_type_id"] == 2
        assert staged["payment_type_id"] == 1

        sql_tuple = bp_mod.build_staging_values_sql(
            normalized,
            raw_uri="s3://raw/evt-ms-1.json",
            raw_bytes=b"{}",
            source="ghn_webhook",
            ingested_at="2026-12-01T14:01:00Z",
        )
        assert "'SHOP-HCM-01'" in sql_tuple
    finally:
        for d in added_paths:
            if d in sys.path:
                sys.path.remove(d)


def test_sync_dimensions_builds_idempotent_merges_and_includes_live_shop() -> None:
    executed: list[str] = []

    def fake_exec(sql: str) -> list[list[object]]:
        executed.append(sql)
        return []

    counts = sync_dimensions.sync_all(
        target="local",
        live_ghn=False,
        live_shop_id="199999",
        executor=fake_exec,
    )
    assert counts["dim_shops"] == len(sync_dimensions.DEFAULT_SHOPS) + 1
    assert counts["dim_provinces"] == len(sync_dimensions.DEFAULT_PROVINCES)
    assert counts["dim_services"] == len(sync_dimensions.DEFAULT_SERVICES)
    assert len(executed) == 3
    assert "MERGE INTO iceberg.ghn_analytics.dim_shops" in executed[0]
    assert "'199999'" in executed[0]
    assert "TRUE" in executed[0]
    assert "MERGE INTO iceberg.ghn_analytics.dim_provinces" in executed[1]
    assert "MERGE INTO iceberg.ghn_analytics.dim_services" in executed[2]

    athena_sql: list[str] = []
    sync_dimensions.sync_all(
        target="athena",
        live_ghn=False,
        live_shop_id="",
        executor=lambda s: (athena_sql.append(s), [])[1],
    )
    assert "MERGE INTO ghn_analytics.dim_shops" in athena_sql[0]
    assert "iceberg." not in athena_sql[0]


def test_sync_dimensions_province_region_classification() -> None:
    assert sync_dimensions.classify_region(201, "Hà Nội", 1) == "North"
    assert sync_dimensions.classify_region(203, "Đà Nẵng", 2) == "Central"
    assert sync_dimensions.classify_region(202, "Hồ Chí Minh", 3) == "South"
    assert sync_dimensions.classify_region(999, "Quảng Ninh", None) == "North"
    assert sync_dimensions.classify_region(998, "Thừa Thiên Huế", None) == "Central"


def test_gold_mart_sql_has_sla_metrics_zero_pii_and_valid_date_filter() -> None:
    for filename, target_table in (
        ("09_refresh_shop_daily_kpis.sql", "iceberg.ghn_analytics.shop_daily_kpis"),
        ("10_refresh_route_kpis.sql", "iceberg.ghn_analytics.route_kpis"),
    ):
        sql = run_lakehouse_local._load_sql_file(filename, day="2026-12-01")
        assert f"MERGE INTO {target_table}" in sql
        for metric in ("sla_met_orders", "sla_evaluated_orders", "sla_compliance_pct", "fadr_pct", "return_rate_pct"):
            assert metric in sql
        for pii_col in ("to_name", "to_phone", "to_address"):
            assert pii_col not in sql
        where_pos = sql.index("WHERE o.created_date = DATE '2026-12-01'")
        last_join_pos = sql.rindex("LEFT JOIN")
        assert where_pos > last_join_pos


def test_realistic_dataset_generator_seasonality_and_determinism() -> None:
    import random
    from datetime import date

    # 11/11 double-day sale spike > weekend > normal weekday
    assert generate_realistic_dataset.day_volume_multiplier(date(2026, 11, 11)) >= 2.0
    assert generate_realistic_dataset.day_volume_multiplier(date(2026, 11, 14)) > 1.0  # Saturday
    assert generate_realistic_dataset.day_volume_multiplier(date(2026, 11, 26)) > 1.0  # Payday

    c1, r1 = generate_realistic_dataset.generate_day_staging_rows(
        date(2026, 11, 11), base_orders=40, rng=random.Random(42), is_recent_day=False
    )
    c2, r2 = generate_realistic_dataset.generate_day_staging_rows(
        date(2026, 11, 11), base_orders=40, rng=random.Random(42), is_recent_day=False
    )
    assert c1 == c2 >= 80
    assert len(r1) == len(r2) > c1
    assert {r["shop_id"] for r in r1}.issubset({s["shop_id"] for s in generate_realistic_dataset.SHOP_PROFILES})
    assert len({r["shop_id"] for r in r1}) >= 6
    tuple_sql = generate_realistic_dataset._row_to_sql_tuple(r1[0])
    assert "DATE '2026-11-11'" in tuple_sql


def test_simulate_webhook_emits_multi_shop_and_route_fields() -> None:
    events = simulate_webhook.generate_order_history(
        "SIM-MS-001",
        flow_type="happy_path",
        shop_id="SHOP-HN-TECH",
        from_province_id=201,
        service_type_id=1,
    )
    assert len(events) == 5
    for ev in events:
        assert ev["ShopID"] == "SHOP-HN-TECH"
        assert ev["FromProvinceID"] == 201
        assert ev["ServiceTypeID"] == 1
        assert ev["ToProvinceID"] in simulate_webhook.PROVINCE_ID_BY_NAME.values()
        assert ev["PaymentTypeID"] in (1, 2)


def test_maintenance_sql_and_local_pruning_cover_staging_and_gold() -> None:
    maint_sql = (ROOT / "sql" / "04_maintenance.sql").read_text(encoding="utf-8")
    assert "DELETE FROM bronze_staging.normalized_orders" in maint_sql
    assert "INTERVAL '7' DAY" in maint_sql
    assert "DELETE FROM bronze_staging.quarantine_records" in maint_sql
    assert "INTERVAL '30' DAY" in maint_sql
    for table in (
        "bronze_staging.normalized_orders",
        "bronze_staging.quarantine_records",
        "ghn_analytics.orders",
        "ghn_analytics.order_events",
        "ghn_analytics.delivery_kpis",
        "ghn_analytics.shop_daily_kpis",
        "ghn_analytics.route_kpis",
    ):
        assert f"OPTIMIZE {table}" in maint_sql
        assert f"VACUUM {table}" in maint_sql

    analytics_src = (ROOT / "cdk" / "stacks" / "analytics_stack.py").read_text(encoding="utf-8")
    assert "PruneBronzeStaging" in analytics_src
    assert "PruneQuarantineRecords" in analytics_src
    assert "ghn_analytics.shop_daily_kpis" in analytics_src
    assert "ghn_analytics.route_kpis" in analytics_src

    executed: list[str] = []
    with patch.object(run_lakehouse_local, "execute_sql", side_effect=lambda s: (executed.append(s), [])[1]):
        run_lakehouse_local.prune_staging(7)
        run_lakehouse_local.prune_quarantine(30)
    assert len(executed) == 2
    assert "DELETE FROM iceberg.bronze_staging.normalized_orders" in executed[0]
    assert "INTERVAL '7' DAY" in executed[0]
    assert "DELETE FROM iceberg.bronze_staging.quarantine_records" in executed[1]
    assert "INTERVAL '30' DAY" in executed[1]
    with pytest.raises(ValueError):
        run_lakehouse_local.prune_staging(0)
    with pytest.raises(ValueError):
        run_lakehouse_local.prune_quarantine(0)


def test_replay_dlq_quarantine_archives_poison_pill_to_s3() -> None:
    import json
    from datetime import UTC, datetime
    from unittest.mock import MagicMock

    import replay_dlq

    fake_s3 = MagicMock()
    fixed_now = datetime(2026, 12, 10, 9, 0, 0, tzinfo=UTC)
    key = replay_dlq.quarantine_dlq_message(
        fake_s3,
        bucket="ghn-analytics-dev-raw",
        dlq_url="https://sqs.ap-southeast-1.amazonaws.com/111111111111/ProcessingDLQ",
        message_id="msg-poison-01",
        raw_body="{not valid json",
        reason="malformed_json_quarantined",
        now=fixed_now,
    )
    assert key == "raw/quarantine/2026-12-10/msg-poison-01.json"
    fake_s3.put_object.assert_called_once()
    kwargs = fake_s3.put_object.call_args.kwargs
    assert kwargs["Bucket"] == "ghn-analytics-dev-raw"
    assert kwargs["Key"] == key
    body = json.loads(kwargs["Body"].decode("utf-8"))
    assert body["message_id"] == "msg-poison-01"
    assert body["reason"] == "malformed_json_quarantined"
    assert body["raw_body"] == "{not valid json"


def test_ghn_order_cli_supports_create_update_cancel_dry_run() -> None:
    import ghn_order_cli

    payload = ghn_order_cli.build_payload(1, "DEMO-UNIT-01")
    assert payload["client_order_code"] == "DEMO-UNIT-01"
    assert payload["service_type_id"] == 2
    assert ghn_order_cli.main(["create", "--dry-run"]) == 0
    assert ghn_order_cli.main(["update", "--order-code", "DEMO1", "--note", "hi", "--dry-run"]) == 0
    assert ghn_order_cli.main(["cancel", "--order-codes", "DEMO1", "--reason", "done", "--dry-run"]) == 0

