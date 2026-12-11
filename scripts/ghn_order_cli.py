#!/usr/bin/env python3
"""Unified CLI for GHN Staging demo order operations (create, update, cancel).

Examples:
    python3 scripts/ghn_order_cli.py create --count 1 --dry-run
    python3 scripts/ghn_order_cli.py update --order-code CODE --note "Updated note" --dry-run
    python3 scripts/ghn_order_cli.py cancel --order-codes CODE1 CODE2 --reason "Demo completed" --dry-run
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")

sys.path.insert(0, str(ROOT / "src" / "lambda" / "ingestor"))
from ghn_client import STAGING_BASE_URL, GhnClient, GhnClientError  # noqa: E402


def build_payload(index: int, client_order_code: str | None = None) -> dict[str, Any]:
    """Return a valid GHN staging create-order payload (synthetic demo values only)."""
    return {
        "to_name": f"Người nhận demo {index}",
        "to_phone": "0987654321",
        "to_address": "72 Lê Thánh Tôn, P. Bến Nghé, Quận 1, TP. Hồ Chí Minh",
        "to_ward_name": "Phường Bến Nghé",
        "to_district_name": "Quận 1",
        "to_province_name": "TP. Hồ Chí Minh",
        "from_name": "Shop demo",
        "from_phone": "0332190444",
        "from_address": "39 Nguyễn Thị Thập, P. Tân Phú, Quận 7, TP. Hồ Chí Minh",
        "from_ward_name": "Phường Tân Phú",
        "from_district_name": "Quận 7",
        "from_province_name": "TP. Hồ Chí Minh",
        "weight": 600,
        "length": 25,
        "width": 20,
        "height": 8,
        "service_type_id": 2,
        "payment_type_id": 1,
        "required_note": "CHOTHUHANG",
        "content": f"Demo order {index} - test parcel",
        "client_order_code": client_order_code
        or f"DEMO-{int(time.time())}-{index}-{uuid.uuid4().hex[:6]}",
        "cod_amount": 0,
    }


def _staging_client(parser: argparse.ArgumentParser, host: str | None) -> tuple[GhnClient, str, str]:
    base = (host or os.environ.get("GHN_BASE_URL", STAGING_BASE_URL)).rstrip("/")
    if base != STAGING_BASE_URL:
        parser.error("only the GHN staging gateway (https://dev-online-gateway.ghn.vn) is permitted")
    token = os.environ.get("GHN_API_TOKEN", "")
    shop = os.environ.get("GHN_SHOP_ID", "")
    if not token or not shop:
        parser.error("set GHN_API_TOKEN and GHN_SHOP_ID in .env")
    return GhnClient(token=token, base_url=base, shop_id=shop), base, shop


def _cmd_create(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    if args.count < 1 or (args.client_order_code and args.count != 1):
        parser.error("--count must be positive; --client-order-code requires --count 1")
    if args.dry_run:
        print(json.dumps(build_payload(1, args.client_order_code), ensure_ascii=True, indent=2))
        return 0

    client, base, shop = _staging_client(parser, args.host)
    print(f"target: {base} (shop {shop})")

    created: list[str] = []
    records: list[dict[str, str]] = []
    for i in range(1, args.count + 1):
        payload = build_payload(i, args.client_order_code)
        try:
            data = client.create_order(payload)
        except GhnClientError as exc:
            print(f"[{i}] failed for client_order_code={payload['client_order_code']}: {exc}", file=sys.stderr)
            continue
        code = str(data.get("order_code", "?"))
        created.append(code)
        records.append(
            {
                "order_code": code,
                "client_order_code": str(payload["client_order_code"]),
                "created_request_at": datetime.now(UTC).isoformat(),
            }
        )
        print(f"[{i}] order_code={code} client_order_code={payload['client_order_code']} fee={data.get('total_fee')}")

    if not created:
        return 1

    output = ROOT / ".local_staging_orders.jsonl"
    with output.open("a", encoding="utf-8") as stream:
        for record in records:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(f"Order codes saved to {output.name}")

    table_name = os.environ.get("LOCAL_WATCHLIST_TABLE_NAME", "ghn-analytics-local-watchlist")
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    if endpoint.startswith(("http://localhost:", "http://127.0.0.1:")):
        try:
            from watchlist import register_order

            os.environ["AWS_ENDPOINT_URL"] = endpoint
            os.environ["AWS_DEFAULT_REGION"] = "ap-southeast-1"
            os.environ["AWS_ACCESS_KEY_ID"] = "test"
            os.environ["AWS_SECRET_ACCESS_KEY"] = "test"
            os.environ["ORDER_WATCHLIST_TABLE"] = table_name
            for code in created:
                register_order(code)
            print(f"registered {len(created)} code(s) in {table_name} for reconciliation.")
        except Exception as exc:  # pragma: no cover
            print(f"warning: could not register in {table_name} ({exc})", file=sys.stderr)
    return 0


def _cmd_update(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    payload: dict[str, Any] = {}
    if args.payload:
        try:
            payload = json.loads(args.payload.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError) as exc:
            parser.error(f"cannot read payload: {exc}")
        if not isinstance(payload, dict):
            parser.error("payload must be a JSON object")
    code = args.order_code.strip()
    if not code:
        parser.error("--order-code cannot be empty")
    if "order_code" in payload and payload["order_code"] != code:
        parser.error("payload order_code conflicts with --order-code")
    payload["order_code"] = code
    if args.note is not None:
        payload["note"] = args.note
    if args.weight is not None:
        if args.weight <= 0:
            parser.error("--weight must be positive")
        payload["weight"] = args.weight
    if len(payload) == 1:
        parser.error("provide --note, --weight or --payload with fields to change")

    if args.dry_run:
        preview = {**payload}
        if "otp" in preview:
            preview["otp"] = "[REDACTED]"
        print(json.dumps(preview, ensure_ascii=True, indent=2))
        return 0

    client, _, _ = _staging_client(parser, args.host)
    try:
        response = client.update_order(payload)
    except (GhnClientError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(response, ensure_ascii=True, indent=2))
    return 0


def _cmd_cancel(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    if any(not code.strip() for code in args.order_codes):
        parser.error("order codes cannot be empty")
    codes = list(dict.fromkeys(code.strip() for code in args.order_codes))
    payload: dict[str, Any] = {"order_codes": codes}
    if args.reason is not None:
        payload["reason"] = args.reason
    if args.reason_code is not None:
        payload["reason_code"] = args.reason_code
    if args.dry_run:
        print(json.dumps(payload, ensure_ascii=True, indent=2))
        return 0

    client, _, _ = _staging_client(parser, args.host)
    try:
        response = client.cancel_orders(payload)
    except (GhnClientError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(response, ensure_ascii=True, indent=2))
    results = response.get("data")
    if not isinstance(results, list) or any(
        not any(
            isinstance(row, dict) and row.get("order_code") == code and row.get("result") is True
            for row in results
        )
        for code in codes
    ):
        print("ERROR: GHN did not confirm cancellation for every requested order", file=sys.stderr)
        return 1
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)

    p_create = sub.add_parser("create", help="Create demo staging order(s)")
    p_create.add_argument("--count", type=int, default=1, help="how many orders to create")
    p_create.add_argument("--client-order-code", help="reuse exact code when retrying one order")
    p_create.add_argument("--host", default=None, help="override GHN_BASE_URL (staging only)")
    p_create.add_argument("--dry-run", action="store_true", help="print payload without calling API")

    p_update = sub.add_parser("update", help="Update a GHN staging order")
    p_update.add_argument("--order-code", required=True, help="GHN order_code")
    p_update.add_argument("--payload", type=Path, help="JSON file with fields to update")
    p_update.add_argument("--note", help="new delivery note")
    p_update.add_argument("--weight", type=int, help="new weight in grams")
    p_update.add_argument("--host", default=None, help="override GHN_BASE_URL (staging only)")
    p_update.add_argument("--dry-run", action="store_true", help="print payload without calling API")

    p_cancel = sub.add_parser("cancel", help="Cancel GHN staging order(s)")
    p_cancel.add_argument("--order-codes", nargs="+", required=True, help="GHN order_code values")
    p_cancel.add_argument("--reason", help="cancellation note")
    p_cancel.add_argument(
        "--reason-code",
        choices=["GHN-CO001", "GHN-CO002", "GHN-CO003", "GHN-CANCEL-OTHER"],
    )
    p_cancel.add_argument("--host", default=None, help="override GHN_BASE_URL (staging only)")
    p_cancel.add_argument("--dry-run", action="store_true", help="print payload without calling API")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.action == "create":
        return _cmd_create(parser, args)
    if args.action == "update":
        return _cmd_update(parser, args)
    return _cmd_cancel(parser, args)


if __name__ == "__main__":
    raise SystemExit(main())

