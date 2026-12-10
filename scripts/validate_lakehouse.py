#!/usr/bin/env python3
"""Validate Bronze -> Staging -> Silver -> Gold invariants for one order/date."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from shared.trino_client import execute_sql  # noqa: E402


def check(label: str, ok: bool, detail: str = "") -> bool:
    print(f"[{'PASS' if ok else 'FAIL'}] {label}{': ' + detail if detail else ''}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--order-code", required=True)
    parser.add_argument("--date", required=True)
    parser.add_argument("--expected-status")
    parser.add_argument("--expected-weight", type=float)
    parser.add_argument("--expected-cod", type=float)
    args = parser.parse_args()
    ok = True

    staging = execute_sql(f"""
        SELECT count(*), count(DISTINCT event_id), max(delivery_attempt), max(phase_rank),
               max(CAST(weight AS double)), max(CAST(cod_amount AS double))
        FROM iceberg.bronze_staging.normalized_orders
        WHERE order_code = '{args.order_code}' AND created_date = DATE '{args.date}'
    """)[0]
    count, distinct_events, attempt, phase, weight, cod = staging
    ok &= check("Bronze staging has rows", count > 0, f"rows={count}")
    ok &= check("Bronze staging event IDs are unique", count == distinct_events, f"rows={count}, distinct={distinct_events}")
    ok &= check("Bronze staging lifecycle fields", attempt is not None and phase is not None, f"attempt={attempt}, phase={phase}")
    if args.expected_weight is not None:
        ok &= check("Bronze staging weight", weight is not None and float(weight) == args.expected_weight, str(weight))
    if args.expected_cod is not None:
        ok &= check("Bronze staging COD", cod is not None and float(cod) == args.expected_cod, str(cod))

    event_summary = execute_sql(f"""
        SELECT count(*), count_if(raw_uri IS NOT NULL AND raw_uri <> '')
        FROM iceberg.ghn_analytics.order_events
        WHERE order_code = '{args.order_code}' AND created_date = DATE '{args.date}'
    """)[0]
    events, events_with_uri = event_summary
    ok &= check("Silver order_events exists", events > 0, f"rows={events}")
    ok &= check("Silver order_events preserves raw_uri", events > 0 and events == events_with_uri, f"with_uri={events_with_uri}/{events}")

    order_rows = execute_sql(f"""
        SELECT order_code, status, is_terminal, delivery_attempt, phase_rank,
               CAST(weight AS double), CAST(cod_amount AS double), raw_uri
        FROM iceberg.ghn_analytics.orders
        WHERE order_code = '{args.order_code}' AND created_date = DATE '{args.date}'
    """)
    ok &= check("Silver current order is unique", len(order_rows) == 1, f"rows={len(order_rows)}")
    if order_rows:
        _, status, terminal, order_attempt, order_phase, order_weight, order_cod, order_raw_uri = order_rows[0]
        if args.expected_status:
            ok &= check("Silver status", status == args.expected_status, str(status))
        ok &= check("Silver lifecycle fields", order_attempt is not None and order_phase is not None, f"attempt={order_attempt}, phase={order_phase}")
        ok &= check("Silver orders preserves raw_uri", bool(order_raw_uri), str(order_raw_uri))
        if args.expected_weight is not None:
            ok &= check("Silver weight", order_weight is not None and float(order_weight) == args.expected_weight, str(order_weight))
        if args.expected_cod is not None:
            ok &= check("Silver COD", order_cod is not None and float(order_cod) == args.expected_cod, str(order_cod))

    gold = execute_sql(f"""
        SELECT count(*), max(total_orders), max(delivered_orders), max(first_attempt_delivered),
               max(mature_cohort_orders), max(fadr_pct), max(return_rate_pct), max(total_cod_amount)
        FROM iceberg.ghn_analytics.delivery_kpis
        WHERE created_date = DATE '{args.date}'
    """)[0]
    ok &= check("Gold KPI is unique", gold[0] == 1, f"rows={gold[0]}")
    ok &= check(
        "Gold KPI has orders",
        (gold[1] or 0) > 0,
        f"total={gold[1]}, delivered={gold[2]}, fadr_pct={gold[5]}, return_rate_pct={gold[6]}, cod={gold[7]}",
    )
    print(f"Lakehouse validation {'PASSED' if ok else 'FAILED'} for {args.order_code}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
