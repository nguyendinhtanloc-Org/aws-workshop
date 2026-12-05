"""Unit tests for Member 5's reconciliation logic and BI KPI privacy guardrails."""
from __future__ import annotations

import json
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import reconcile_pipeline  # noqa: E402


def test_compare_layers_zero_drift_across_raw_and_normalised_statuses() -> None:
    report = reconcile_pipeline.compare_layers(
        expected_orders={"O1": "delivered", "O2": "cancelled", "O3": "in_transit"},
        ddb_orders={"O1": "delivered", "O2": "cancelled", "O3": "in_transit"},
        # Iceberg stores raw GHN statuses; reconciler normalises both sides before MD5 comparison.
        iceberg_orders={"O1": "delivered", "O2": "cancel", "O3": "delivering"},
    )
    assert report["passed"] is True
    assert report["drift_count"] == 0
    assert report["drift_pct"] == 0.0
    assert report["checksums_md5"]["source"] == report["checksums_md5"]["dynamodb"]
    assert report["checksums_md5"]["dynamodb"] == report["checksums_md5"]["iceberg"]


def test_compare_layers_detects_missing_and_mismatched_orders() -> None:
    report = reconcile_pipeline.compare_layers(
        expected_orders={"O1": "delivered", "O2": "returned"},
        ddb_orders={"O1": "delivered"},
        iceberg_orders={"O1": "delivered", "O2": "delivering"},
    )
    assert report["passed"] is False
    assert report["missing_in_ddb"] == ["O2"]
    assert report["status_mismatch_iceberg"] == ["O2"]
    assert report["drift_count"] == 1
    assert report["drift_pct"] == 50.0


def test_load_expected_orders_from_jsonl_respects_state_machine_priority() -> None:
    events = [
        # Out-of-order: delivered arrives BEFORE a clock-skewed later delivering event
        {
            "OrderCode": "O-TERM",
            "Status": "delivered",
            "CreatedDate": "2026-12-01T08:00:00Z",
            "Time": "2026-12-01T11:00:00Z",
            "log": [{"status": "delivered", "updated_date": "2026-12-01T11:00:00Z"}],
        },
        {
            "OrderCode": "O-TERM",
            "Status": "delivering",
            "CreatedDate": "2026-12-01T08:00:00Z",
            "Time": "2026-12-01T11:05:00Z",
            "log": [{"status": "delivering", "updated_date": "2026-12-01T11:05:00Z"}],
        },
        # Retry loop: attempt 2 delivering overwrites attempt 1 delivery_fail
        {
            "OrderCode": "O-RETRY",
            "Status": "delivery_fail",
            "CreatedDate": "2026-12-01T08:00:00Z",
            "Time": "2026-12-01T10:00:00Z",
            "log": [
                {"status": "delivering", "updated_date": "2026-12-01T09:00:00Z"},
                {"status": "delivery_fail", "updated_date": "2026-12-01T10:00:00Z"},
            ],
        },
        {
            "OrderCode": "O-RETRY",
            "Status": "delivering",
            "CreatedDate": "2026-12-01T08:00:00Z",
            "Time": "2026-12-01T12:00:00Z",
            "log": [
                {"status": "delivering", "updated_date": "2026-12-01T09:00:00Z"},
                {"status": "delivery_fail", "updated_date": "2026-12-01T10:00:00Z"},
                {"status": "delivering", "updated_date": "2026-12-01T12:00:00Z"},
            ],
        },
    ]
    with tempfile.TemporaryDirectory() as tmp:
        jsonl = Path(tmp) / "events.jsonl"
        jsonl.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
        expected = reconcile_pipeline.load_expected_orders_from_jsonl(jsonl, date_filter="2026-12-01")
    assert expected == {"O-TERM": "delivered", "O-RETRY": "in_transit"}


def test_quicksight_kpi_sql_only_uses_gold_and_masked_views() -> None:
    sql_path = ROOT / "quicksight" / "kpi_queries.sql"
    assert sql_path.exists(), "quicksight/kpi_queries.sql must exist"
    raw_sql = sql_path.read_text(encoding="utf-8")
    # Strip SQL line comments so references in prose comments are ignored.
    code_only = "\n".join(
        line for line in raw_sql.splitlines() if not line.strip().startswith("--")
    )
    assert "delivery_kpis" in code_only
    assert "shop_daily_kpis" in code_only
    assert "route_kpis" in code_only
    assert "orders_masked" in code_only
    # Must never query unmasked silver orders table or raw PII columns.
    assert not re.search(r"ghn_analytics\.orders\b(?!_masked)", code_only)
    for raw_pii_col in ("to_phone", "to_name", "to_address"):
        assert not re.search(rf"\b{raw_pii_col}\b(?!_masked)", code_only), (
            f"BI query must not reference unmasked PII column {raw_pii_col}"
        )
