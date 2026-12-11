"""Execute SQL through Trino for Bronze, Silver and Gold jobs."""
from __future__ import annotations

import json
import os
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

STARTUP_RETRY_ATTEMPTS = 20
STARTUP_BACKOFF_MAX_SECONDS = 2.0


def _is_transient_startup_error(message: str) -> bool:
    lowered = message.lower()
    return (
        "still initializing" in lowered
        or "server_starting_up" in lowered
        or "no nodes available" in lowered
    )


def execute_sql(sql: str, session_properties: dict[str, str] | None = None) -> list:
    """Wait for the Trino query to finish, retrying transient Trino startup errors."""
    endpoint = os.environ.get("TRINO_ENDPOINT", "http://localhost:8080").rstrip("/") + "/v1/statement"
    headers = {"X-Trino-User": "pipeline-writer"}
    if session_properties:
        headers["X-Trino-Session"] = ",".join(f"{k}={v}" for k, v in session_properties.items())

    for attempt in range(STARTUP_RETRY_ATTEMPTS):
        request = Request(endpoint, data=sql.encode("utf-8"), headers=headers)
        rows: list = []
        retry_startup = False
        while True:
            try:
                with urlopen(request, timeout=60) as response:
                    result = json.load(response)
            except URLError:
                if attempt < STARTUP_RETRY_ATTEMPTS - 1:
                    retry_startup = True
                    break
                raise
            if "error" in result:
                err_msg = str(result["error"].get("message", "unknown Trino error"))
                if _is_transient_startup_error(err_msg) and attempt < STARTUP_RETRY_ATTEMPTS - 1:
                    retry_startup = True
                    break
                raise RuntimeError(f"Trino: {err_msg}")
            rows.extend(result.get("data", []))
            if "nextUri" not in result:
                return rows
            request = Request(result["nextUri"], headers=headers)
        if retry_startup:
            time.sleep(min(0.5 * (1.4**attempt), STARTUP_BACKOFF_MAX_SECONDS))
            continue
    raise RuntimeError("Trino: exceeded startup retry budget")
