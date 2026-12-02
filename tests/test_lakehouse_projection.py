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

import run_lakehouse_local  # noqa: E402
from demo_lakehouse_dataset import build_demo_events  # noqa: E402
from project_bronze_to_staging import project_record  # noqa: E402
from run_lakehouse_local import TERMINAL_STATUS_SQL  # noqa: E402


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
        raw_uri="s3://ghn-analytics-bronze/raw/evt-1.json",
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
    for retryable in ("'failed'", "'delivery_fail'", "'return_fail'", "'returning'"):
        assert retryable not in TERMINAL_STATUS_SQL
    for terminal in ("'delivered'", "'returned'", "'cancel'", "'cancelled'", "'exception'", "'lost'", "'damage'", "'scrap'"):
        assert terminal in TERMINAL_STATUS_SQL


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

