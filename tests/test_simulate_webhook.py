"""Unit tests for Member 5's GHN Webhook Simulator & Chaos Event Generator."""
from __future__ import annotations

import hashlib
import hmac
import json
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import simulate_webhook  # noqa: E402


def test_compute_hmac_matches_sha256_digest() -> None:
    body = b'{"OrderCode":"GHN001","Status":"delivered"}'
    secret = "unit-test-secret"
    expected = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    assert simulate_webhook.compute_hmac(body, secret) == expected


def test_generate_order_history_covers_all_four_flows() -> None:
    base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=UTC)
    for flow, expected_statuses in simulate_webhook.STATUS_FLOWS.items():
        events = simulate_webhook.generate_order_history(
            order_code=f"GHN-{flow}",
            flow_type=flow,
            base_time=base_time,
        )
        assert [ev["Status"] for ev in events] == expected_statuses
        assert events[0]["Type"] == "create"
        assert all(ev["Type"] == "switch_status" for ev in events[1:])
        assert len(events[-1]["log"]) == len(expected_statuses)


def test_generate_order_history_clock_skew_rewinds_terminal_event() -> None:
    base_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=UTC)
    events = simulate_webhook.generate_order_history(
        order_code="GHN-SKEW-001",
        flow_type="happy_path",
        base_time=base_time,
        inject_clock_skew=True,
    )
    assert len(events) == 5
    t_last = datetime.fromisoformat(events[-1]["Time"])
    t_prev = datetime.fromisoformat(events[-2]["Time"])
    # Clock skew pulls the final event backward by 30 minutes relative to its natural step.
    assert (t_last - t_prev).total_seconds() <= 90 * 60


def test_generate_10k_sample_dataset_distribution_and_anomalies() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        output = Path(tmp) / "10k_orders.jsonl"
        stats = simulate_webhook.generate_10k_sample_dataset(str(output))

        assert stats["orders"] == 10000
        assert stats["clock_skew_orders"] == 500
        assert stats["out_of_order_orders"] >= 500
        assert (
            stats["happy_path"]
            + stats["retry_delivery"]
            + stats["return_to_sender"]
            + stats["cancelled_early"]
            == 10000
        )

        lines = output.read_text(encoding="utf-8").splitlines()
        assert len(lines) == stats["events"]
        sample_first = json.loads(lines[0])
        assert sample_first["OrderCode"] == "GHN000001"
        assert "Status" in sample_first and "log" in sample_first
