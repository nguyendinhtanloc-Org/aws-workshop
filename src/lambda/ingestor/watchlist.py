"""Shared watchlist registration; resource API preserves Python value types."""
from __future__ import annotations

import os
import time
from datetime import UTC, datetime
from typing import Any

WATCHLIST_OPEN_TTL_SECONDS = 90 * 86400
WATCHLIST_TERMINAL_TTL_SECONDS = 30 * 86400

_ddb_resources: dict[tuple[str, str], Any] = {}


def _watchlist_table(name: str) -> Any:
    import boto3

    endpoint = os.environ.get("AWS_ENDPOINT_URL", "")
    region = os.environ.get("AWS_DEFAULT_REGION", "")
    cache_key = (endpoint, region)
    if cache_key not in _ddb_resources:
        _ddb_resources[cache_key] = boto3.resource("dynamodb")
    return _ddb_resources[cache_key].Table(name)


def is_terminal(status: str) -> bool:
    """Return whether this GHN status ends watchlist tracking."""
    return status in {
        "delivered",
        "returned",
        "cancel",
        "cancelled",
        "exception",
        "lost",
        "damage",
        "scrap",
    }


def register_order(code: str, status: str | None = None) -> None:
    """Register or close an order in the reconciliation watchlist with bounded TTL."""
    name = os.environ.get("ORDER_WATCHLIST_TABLE")
    if not name:
        return

    now_dt = datetime.now(UTC)
    now_epoch = int(time.time())
    reached_terminal = bool(status and is_terminal(status))

    if reached_terminal:
        _watchlist_table(name).update_item(
            Key={"pk": "#WATCH", "sk": code},
            UpdateExpression=(
                "SET registered_at = if_not_exists(registered_at, :now), "
                "terminal = :true, last_status = :status, #ttl = :ttl"
            ),
            ExpressionAttributeNames={"#ttl": "ttl"},
            ExpressionAttributeValues={
                ":now": now_dt.isoformat(),
                ":true": True,
                ":status": str(status),
                ":ttl": now_epoch + WATCHLIST_TERMINAL_TTL_SECONDS,
            },
        )
    else:
        _watchlist_table(name).update_item(
            Key={"pk": "#WATCH", "sk": code},
            UpdateExpression=(
                "SET registered_at = if_not_exists(registered_at, :now), "
                "terminal = if_not_exists(terminal, :false), "
                "#ttl = if_not_exists(#ttl, :ttl)"
            ),
            ExpressionAttributeNames={"#ttl": "ttl"},
            ExpressionAttributeValues={
                ":now": now_dt.isoformat(),
                ":false": False,
                ":ttl": now_epoch + WATCHLIST_OPEN_TTL_SECONDS,
            },
        )
