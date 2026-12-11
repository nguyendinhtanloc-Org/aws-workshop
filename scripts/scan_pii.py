#!/usr/bin/env python3
"""Static PII guardrail for the lakehouse, BI SQL, fixtures and Lambda logs.

Raw/silver ingestion code is allowed to carry PII because those layers are
protected storage. This scan checks public BI surfaces and operational logs,
where PII must not appear. It is deliberately dependency-free so CI can run it
without AWS, Trino or credentials.
"""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PII_COLUMNS = ("to_name", "to_phone", "to_address")
PHONE = re.compile(r"\b0\d{9}\b")


def check(condition: bool, message: str, findings: list[str]) -> None:
    if not condition:
        findings.append(message)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    findings: list[str] = []

    masked = (ROOT / "sql/05_create_masked_views.sql").read_text(encoding="utf-8")
    gold_files = (
        "sql/07_refresh_gold_kpis.sql",
        "sql/09_refresh_shop_daily_kpis.sql",
        "sql/10_refresh_route_kpis.sql",
    )
    bi = (ROOT / "quicksight/kpi_queries.sql").read_text(encoding="utf-8")
    check("orders_masked" in masked, "masked view is missing", findings)
    check("to_address" not in masked, "masked view exposes to_address", findings)
    check("to_name_masked" in masked and "to_phone_masked" in masked, "masked aliases missing", findings)
    check("REDACTED" in masked, "masked view does not preserve REDACTED", findings)
    for gold_rel in gold_files:
        gold = (ROOT / gold_rel).read_text(encoding="utf-8")
        for column in PII_COLUMNS:
            check(column not in gold, f"{gold_rel} contains raw PII column {column}", findings)
    # Masked aliases are safe; only a bare source-column reference is a leak.
    for column in PII_COLUMNS:
        check(
            not re.search(rf"(?<![A-Za-z0-9_]){column}(?!_masked)(?![A-Za-z0-9_])", bi),
            f"BI SQL contains raw PII column {column}",
            findings,
        )
    check("orders_masked" in bi, "BI SQL does not reference orders_masked", findings)
    check(not re.search(r"ghn_analytics\.orders\b(?!_masked)", bi), "BI SQL reads raw orders", findings)

    for path in (ROOT / "fixtures/ghn").glob("*.json"):
        text = path.read_text(encoding="utf-8")
        check(not PHONE.search(text), f"fixture contains a phone-like value: {path.name}", findings)
        try:
            json.loads(text)
        except json.JSONDecodeError as exc:
            findings.append(f"fixture is invalid JSON {path.name}: {exc}")

    processor = (ROOT / "src/lambda/processor/handler.py").read_text(encoding="utf-8")
    ingestor = (ROOT / "src/lambda/ingestor/webhook_handler.py").read_text(encoding="utf-8")
    replay_dlq = (ROOT / "scripts/replay_dlq.py").read_text(encoding="utf-8")
    check("raw=%s" not in processor, "processor logs a raw order payload", findings)
    check(
        "_sanitize_order_preview" in replay_dlq and "print(f\"            {json.dumps(order," not in replay_dlq,
        "replay_dlq dry-run prints unmasked order payload",
        findings,
    )
    log_lines = "\n".join(line for line in ingestor.splitlines() if "logger." in line)
    check(
        not re.search(r"logger\.[^(]+\([^\n]*(?:to_name|to_phone|to_address|payload=|raw=|raw_order_payload)", log_lines),
        "webhook handler logs PII or a raw payload",
        findings,
    )

    if not args.quiet:
        print(f"[{'PASS' if not findings else 'FAIL'}] PII scan: {len(findings)} finding(s)")
        for finding in findings:
            print(f"[FAIL] {finding}")
    return 1 if findings else 0


if __name__ == "__main__":
    raise SystemExit(main())
