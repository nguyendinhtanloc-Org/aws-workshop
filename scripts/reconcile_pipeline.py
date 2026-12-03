#!/usr/bin/env python3
"""Reconcile order counts, states and MD5 checksums across Source, DynamoDB and Iceberg.

Usage:
    python3 scripts/reconcile_pipeline.py --date 2026-12-01
    python3 scripts/reconcile_pipeline.py --source-jsonl /tmp/10k_orders.jsonl --date 2026-12-01
    python3 scripts/reconcile_pipeline.py --prefix CHAOS- --date 2026-12-01 --json
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib.util
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")

REGION = "ap-southeast-1"


def _load_module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, str(path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load module {name} from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _normalise_status_map() -> dict[str, str]:
    tf = _load_module("_recon_transformer", ROOT / "src" / "lambda" / "processor" / "transformer.py")
    return dict(tf.STATUS_NORMALISATION)


def normalise_status(status: str) -> str:
    """Map raw GHN status strings onto the canonical Serving status vocabulary."""
    mapping = _normalise_status_map()
    return mapping.get(status, status)


def status_checksum(orders_by_code: dict[str, str]) -> str:
    """Compute a deterministic MD5 digest over sorted (order_code, status) pairs."""
    digest = hashlib.md5(usedforsecurity=False)
    for code in sorted(orders_by_code):
        digest.update(f"{code}:{orders_by_code[code]}\n".encode())
    return digest.hexdigest()


def _state_rank(item: dict[str, Any]) -> tuple[int, int, int, str]:
    return (
        1 if item.get("is_terminal") else 0,
        int(item.get("delivery_attempt") or 1),
        int(item.get("phase_rank") or 0),
        str(item.get("updated_at") or ""),
    )


def _should_overwrite(existing: dict[str, Any], incoming: dict[str, Any]) -> bool:
    """Mirror OrderWriter's Two-Level State Machine priority rules."""
    if existing.get("is_terminal"):
        return False
    if incoming.get("is_terminal"):
        return True
    return _state_rank(incoming) > _state_rank(existing)


def load_expected_orders_from_jsonl(
    path: Path,
    *,
    prefix: str = "",
    date_filter: str | None = None,
) -> dict[str, str]:
    """Fold a webhook JSONL file via the Two-Level State Machine into expected final states."""
    ingestor_dir = str(ROOT / "src" / "lambda" / "ingestor")
    if ingestor_dir not in sys.path:
        sys.path.insert(0, ingestor_dir)
    webhook_mod = _load_module("_recon_webhook", ROOT / "src" / "lambda" / "ingestor" / "webhook_handler.py")
    tf = _load_module("_recon_transformer", ROOT / "src" / "lambda" / "processor" / "transformer.py")

    folded: dict[str, dict[str, Any]] = {}
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            line = line.strip()
            if not line:
                continue
            raw = json.loads(line)
            normalised = webhook_mod.parse_webhook_payload(raw)
            item = tf.transform_order(normalised)
            code = str(item["order_code"])
            if prefix and not code.startswith(prefix):
                continue
            if date_filter and item["sk"] != date_filter:
                continue
            current = folded.get(code)
            if current is None or _should_overwrite(current, item):
                folded[code] = item

    return {code: str(item["status"]) for code, item in folded.items()}


def compare_layers(
    *,
    expected_orders: dict[str, str] | None,
    ddb_orders: dict[str, str],
    iceberg_orders: dict[str, str],
) -> dict[str, Any]:
    """Compare order counts, states, and MD5 checksums across pipeline layers."""
    norm_ddb = {k: normalise_status(v) for k, v in ddb_orders.items()}
    norm_iceberg = {k: normalise_status(v) for k, v in iceberg_orders.items()}
    norm_expected = (
        {k: normalise_status(v) for k, v in expected_orders.items()}
        if expected_orders is not None
        else None
    )

    baseline = norm_expected if norm_expected is not None else norm_ddb
    baseline_keys = set(baseline)
    ddb_keys = set(norm_ddb)
    iceberg_keys = set(norm_iceberg)

    missing_in_ddb = sorted(baseline_keys - ddb_keys)
    extra_in_ddb = sorted(ddb_keys - baseline_keys)
    mismatch_ddb = sorted(
        k for k in (baseline_keys & ddb_keys) if baseline[k] != norm_ddb[k]
    )

    missing_in_iceberg = sorted(baseline_keys - iceberg_keys)
    extra_in_iceberg = sorted(iceberg_keys - baseline_keys)
    mismatch_iceberg = sorted(
        k for k in (baseline_keys & iceberg_keys) if baseline[k] != norm_iceberg[k]
    )

    drifted_codes = (
        set(missing_in_ddb)
        | set(extra_in_ddb)
        | set(mismatch_ddb)
        | set(missing_in_iceberg)
        | set(extra_in_iceberg)
        | set(mismatch_iceberg)
    )
    universe = baseline_keys | ddb_keys | iceberg_keys
    drift_pct = round(100.0 * len(drifted_codes) / len(universe), 4) if universe else 0.0

    baseline_md5 = status_checksum(baseline)
    ddb_md5 = status_checksum(norm_ddb)
    iceberg_md5 = status_checksum(norm_iceberg)

    passed = (
        len(drifted_codes) == 0
        and baseline_md5 == ddb_md5 == iceberg_md5
    )

    return {
        "passed": passed,
        "counts": {
            "source": len(norm_expected) if norm_expected is not None else None,
            "dynamodb": len(norm_ddb),
            "iceberg": len(norm_iceberg),
        },
        "checksums_md5": {
            "source": baseline_md5 if norm_expected is not None else None,
            "dynamodb": ddb_md5,
            "iceberg": iceberg_md5,
        },
        "drift_count": len(drifted_codes),
        "drift_pct": drift_pct,
        "missing_in_ddb": missing_in_ddb[:20],
        "extra_in_ddb": extra_in_ddb[:20],
        "status_mismatch_ddb": mismatch_ddb[:20],
        "missing_in_iceberg": missing_in_iceberg[:20],
        "extra_in_iceberg": extra_in_iceberg[:20],
        "status_mismatch_iceberg": mismatch_iceberg[:20],
    }


def _validate_iso_date(day: str) -> str:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        raise ValueError(f"invalid ISO date {day!r}; expected YYYY-MM-DD")
    return day


def fetch_ddb_orders(
    table_name: str,
    endpoint: str,
    *,
    prefix: str = "",
    date_filter: str | None = None,
) -> dict[str, str]:
    """Scan DynamoDB Orders table and return {order_code: status}."""
    import boto3

    ddb = boto3.resource(
        "dynamodb",
        endpoint_url=endpoint,
        region_name=REGION,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )
    table = ddb.Table(table_name)
    result: dict[str, str] = {}
    kwargs: dict[str, Any] = {}
    while True:
        resp = table.scan(**kwargs)
        for item in resp.get("Items", []):
            code = str(item.get("order_code", ""))
            if not code:
                continue
            if prefix and not code.startswith(prefix):
                continue
            if date_filter and str(item.get("sk", "")) != date_filter:
                continue
            result[code] = str(item.get("status", ""))
        if not resp.get("LastEvaluatedKey"):
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return result


def fetch_iceberg_orders(
    *,
    prefix: str = "",
    date_filter: str | None = None,
) -> dict[str, str]:
    """Query Iceberg Silver orders table via Trino and return {order_code: status}."""
    from shared.trino_client import execute_sql

    clauses: list[str] = []
    if date_filter:
        clauses.append(f"created_date = DATE '{_validate_iso_date(date_filter)}'")
    if prefix:
        safe_prefix = prefix.replace("'", "''")
        clauses.append(f"order_code LIKE '{safe_prefix}%'")
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = execute_sql(f"SELECT order_code, status FROM iceberg.ghn_analytics.orders {where_sql}")
    return {str(code): str(status) for code, status in rows}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-jsonl", type=Path, help="expected webhook events JSONL file")
    parser.add_argument("--date", help="filter orders by created_date YYYY-MM-DD")
    parser.add_argument("--prefix", default="", help="filter orders by order_code prefix")
    parser.add_argument(
        "--table",
        default=os.environ.get("LOCAL_ORDERS_TABLE_NAME", "ghn-analytics-local-orders"),
        help="DynamoDB orders table name",
    )
    parser.add_argument("--json", action="store_true", dest="as_json", help="emit JSON report")
    args = parser.parse_args()

    if args.date:
        _validate_iso_date(args.date)

    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    expected = (
        load_expected_orders_from_jsonl(args.source_jsonl, prefix=args.prefix, date_filter=args.date)
        if args.source_jsonl
        else None
    )
    ddb_orders = fetch_ddb_orders(args.table, endpoint, prefix=args.prefix, date_filter=args.date)
    iceberg_orders = fetch_iceberg_orders(prefix=args.prefix, date_filter=args.date)
    report = compare_layers(
        expected_orders=expected,
        ddb_orders=ddb_orders,
        iceberg_orders=iceberg_orders,
    )

    if args.as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        counts = report["counts"]
        md5s = report["checksums_md5"]
        status_tag = "PASS" if report["passed"] else "FAIL"
        print("=== Pipeline Cross-Layer Reconciliation ===")
        if counts["source"] is not None:
            print(f"  Source JSONL : count={counts['source']}  md5={md5s['source']}")
        print(f"  DynamoDB     : count={counts['dynamodb']}  md5={md5s['dynamodb']}")
        print(f"  Iceberg      : count={counts['iceberg']}  md5={md5s['iceberg']}")
        print(f"[{status_tag}] Drift = {report['drift_pct']:.2f}% ({report['drift_count']} order(s))")
        if not report["passed"]:
            for key in (
                "missing_in_ddb",
                "extra_in_ddb",
                "status_mismatch_ddb",
                "missing_in_iceberg",
                "extra_in_iceberg",
                "status_mismatch_iceberg",
            ):
                if report[key]:
                    print(f"  {key}: {report[key]}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
