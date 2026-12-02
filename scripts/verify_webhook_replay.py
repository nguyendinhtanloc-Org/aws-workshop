#!/usr/bin/env python3
"""End-to-end webhook replay test: send identical webhook twice via tunnel and verify Lakehouse."""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]

with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")


def _default_tunnel_url() -> str:
    domain = os.environ.get("NGROK_DOMAIN", "").strip()
    if not domain:
        return ""
    if domain.startswith(("http://", "https://")):
        return domain.rstrip("/")
    return f"https://{domain.rstrip('/')}"


def _build_payload(day: str) -> dict[str, object]:
    return {
        "OrderCode": "REPLAY-TEST-001",
        "ClientOrderCode": "REPLAY-TEST-001",
        "Type": "switch_status",
        "Status": "delivered",
        "CreatedDate": f"{day}T00:00:00Z",
        "Time": f"{day}T10:00:00Z",
        "FinishDate": f"{day}T12:30:00Z",
        "Weight": 800,
        "CODAmount": 150000,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tunnel-url",
        default=_default_tunnel_url(),
        help="public tunnel base URL (defaults to https://<NGROK_DOMAIN> from .env)",
    )
    parser.add_argument(
        "--token",
        default=os.environ.get("GHN_CALLBACK_SHARED_TOKEN", ""),
        help="X-GHN-Webhook-Token header value (defaults to GHN_CALLBACK_SHARED_TOKEN from .env)",
    )
    parser.add_argument(
        "--date",
        default=datetime.now(UTC).strftime("%Y-%m-%d"),
        help="UTC date YYYY-MM-DD for test order and lakehouse refresh (default: today UTC)",
    )
    args = parser.parse_args()
    if not args.tunnel_url:
        print("[FAIL] Missing --tunnel-url and NGROK_DOMAIN is not set in .env", file=sys.stderr)
        return 1
    if not args.token:
        print("[FAIL] Missing --token and GHN_CALLBACK_SHARED_TOKEN is not set in .env", file=sys.stderr)
        return 1

    body = json.dumps(_build_payload(args.date), separators=(",", ":")).encode()
    headers = {
        "Content-Type": "application/json",
        "x-ghn-webhook-token": args.token,
        "ngrok-skip-browser-warning": "true",
    }
    for label in ("Replay 1", "Replay 2"):
        req = Request(
            f"{args.tunnel_url.rstrip('/')}/webhook/ghn",
            data=body,
            method="POST",
            headers=headers,
        )
        with urlopen(req, timeout=30) as response:
            response_body = response.read().decode()
            print(f"[{'PASS' if response.status == 200 else 'FAIL'}] {label} -> HTTP {response.status}: {response_body}")
            if response.status != 200:
                return 1
    commands = [
        [sys.executable, str(ROOT / "scripts" / "run_processor_local.py"), "--max-messages", "5", "--wait", "2"],
        [sys.executable, str(ROOT / "scripts" / "project_bronze_to_staging.py"), "--date", args.date],
        [sys.executable, str(ROOT / "scripts" / "run_lakehouse_local.py"), "--date", args.date, "--gold"],
        [sys.executable, str(ROOT / "scripts" / "validate_lakehouse.py"), "--order-code", "REPLAY-TEST-001", "--date", args.date, "--expected-status", "delivered", "--expected-weight", "800", "--expected-cod", "150000"],
    ]
    for command in commands:
        result = subprocess.run(command, cwd=ROOT)
        if result.returncode:
            return result.returncode
    print("Webhook replay E2E verification PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
