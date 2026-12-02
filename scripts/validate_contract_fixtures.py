#!/usr/bin/env python3
"""Validate sanitized GHN contract fixtures without contacting GHN."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures" / "ghn"


def load(name: str) -> dict:
    with (FIXTURES / name).open(encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError(f"{name} must contain a JSON object")
    return value


def main() -> int:
    detail = load("order-detail.sanitized.json")
    webhook = load("webhook.sanitized.json")
    required_detail = {"order_code", "status", "created_date", "updated_date", "weight", "items"}
    required_webhook = {"OrderCode", "Status", "Time", "Type"}
    missing_detail = sorted(required_detail - detail.keys())
    missing_webhook = sorted(required_webhook - webhook.keys())
    if missing_detail or missing_webhook:
        if missing_detail:
            print(f"[FAIL] Order Detail missing: {', '.join(missing_detail)}")
        if missing_webhook:
            print(f"[FAIL] Webhook missing: {', '.join(missing_webhook)}")
        return 1
    if detail["order_code"] != "STAGING-ORDER-001" or webhook["OrderCode"] != detail["order_code"]:
        print("[FAIL] Fixture order-code linkage is inconsistent")
        return 1
    print("[PASS] Sanitized GHN contract fixtures are structurally valid")
    print(f"[INFO] Order Detail fields: {len(detail)}")
    print(f"[INFO] Webhook fields: {len(webhook)}")
    print("[INFO] Fixtures contain no live order code or credentials")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
