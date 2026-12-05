#!/usr/bin/env python3
"""Verify BI KPI queries and PII masking on local Trino using quicksight/kpi_queries.sql.

Usage:
    python3 scripts/verify_bi_kpis.py
    python3 scripts/verify_bi_kpis.py --export-dir /tmp/bi_export
"""
from __future__ import annotations

import argparse
import csv
import html
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from shared.trino_client import execute_sql  # noqa: E402

RAW_PHONE_PATTERN = re.compile(r"\b0\d{9}\b")


def ensure_local_masked_view() -> str:
    """Create iceberg.ghn_analytics.orders_masked in local Trino from sql/05_create_masked_views.sql.

    AWS Athena (Glue catalog) creates a SQL view directly. Trino 435 against the
    local Iceberg REST catalog does not support `createView`, so we fall back to
    materialising the exact same masked `SELECT` projection as an Iceberg table.
    """
    raw = (ROOT / "sql" / "05_create_masked_views.sql").read_text(encoding="utf-8")
    lines = [line for line in raw.splitlines() if not line.strip().startswith("--")]
    sql = "\n".join(lines).strip().rstrip(";")
    trino_sql = re.sub(r"(?<!iceberg\.)\bghn_analytics\.", "iceberg.ghn_analytics.", sql)
    try:
        execute_sql(trino_sql)
        return "view"
    except RuntimeError as exc:
        msg = str(exc)
        if "createView is not supported" not in msg and "Table already exists" not in msg:
            raise
    select_match = re.search(r"\bAS\s+(SELECT\b.*)", trino_sql, flags=re.IGNORECASE | re.DOTALL)
    if not select_match:
        raise RuntimeError("could not extract SELECT body from sql/05_create_masked_views.sql")
    select_body = select_match.group(1)
    execute_sql("DROP TABLE IF EXISTS iceberg.ghn_analytics.orders_masked")
    execute_sql(
        "CREATE TABLE iceberg.ghn_analytics.orders_masked "
        f"WITH (format = 'PARQUET', format_version = 2) AS {select_body}"
    )
    return "table (Trino REST fallback)"


def load_named_kpi_queries(path: Path) -> list[tuple[str, str]]:
    """Parse named SQL blocks (-- KPI-1: ...) from quicksight/kpi_queries.sql."""
    text = path.read_text(encoding="utf-8")
    queries: list[tuple[str, str]] = []
    for chunk in text.split(";"):
        lines = chunk.splitlines()
        label = ""
        sql_lines: list[str] = []
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("--"):
                if not label and (
                    stripped.startswith("-- KPI-") or stripped.startswith("-- PRIVACY-")
                ):
                    label = stripped.lstrip("- ").strip()
            elif stripped:
                sql_lines.append(line)
        if sql_lines:
            query_sql = "\n".join(sql_lines).strip()
            trino_sql = re.sub(r"(?<!iceberg\.)\bghn_analytics\.", "iceberg.ghn_analytics.", query_sql)
            queries.append((label or f"QUERY-{len(queries) + 1}", trino_sql))
    return queries


def check(label: str, ok: bool, detail: str = "") -> bool:
    print(f"[{'PASS' if ok else 'FAIL'}] {label}{': ' + detail if detail else ''}")
    return ok


def _export_csv(export_dir: Path, slug: str, rows: list[list[Any]]) -> Path:
    export_dir.mkdir(parents=True, exist_ok=True)
    out = export_dir / f"{slug}.csv"
    with out.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        for row in rows:
            writer.writerow(row)
    return out


SECTION_HEADERS: dict[str, list[str]] = {
    "KPI-1": ["Date", "Total Orders", "Delivered", "1st-Attempt Delivered", "1st-Attempt Completed", "FADR (%)"],
    "KPI-2": ["Date", "Returned", "Failed", "Mature Cohort", "Return Rate (%)"],
    "KPI-3": ["Date", "Delivered Orders", "Avg Lead Time (h)"],
    "KPI-4": ["Date", "Province ID", "Orders", "Delivered", "Returned", "Shipping Fee (VND)", "COD (VND)", "Avg Lead Time (h)"],
    "KPI-5": ["Shop ID", "Shop Name", "Category", "Orders", "FADR (%)", "Return Rate (%)", "SLA (%)", "COD (VND)", "Shipping Fee (VND)"],
    "KPI-6": ["Origin", "Origin Region", "Destination", "Dest Region", "Inter-Region", "Orders", "Avg Lead Time (h)", "SLA (%)", "Return Rate (%)"],
    "KPI-7": ["Service ID", "Service Name", "Inter-Region", "Orders", "Avg Lead Time (h)", "SLA (%)", "Shipping Fee (VND)"],
    "PRIVACY-CHECK": ["Order Code", "Date", "Status", "Attempt", "Province ID", "Recipient (Masked)", "Phone (Masked)", "Shipping Fee", "COD"],
}


def _export_html_dashboard(out_path: Path, results: list[tuple[str, list[list[Any]]]]) -> Path:
    """Render a print-ready local BI dashboard HTML (Save as PDF via browser at $0 cost)."""
    by_key = {label.split(":")[0].strip(): rows for label, rows in results}
    kpi1 = by_key.get("KPI-1", [])
    kpi2 = by_key.get("KPI-2", [])
    kpi3 = by_key.get("KPI-3", [])
    kpi5 = by_key.get("KPI-5", [])

    total_orders = sum(int(r[1] or 0) for r in kpi1)
    fadr_vals = [float(r[5]) for r in kpi1 if r[5] is not None]
    rr_vals = [float(r[4]) for r in kpi2 if r[4] is not None]
    lt_vals = [float(r[2]) for r in kpi3 if r[2] is not None]
    sla_vals = [float(r[6]) for r in kpi5 if len(r) > 6 and r[6] is not None]

    avg_fadr = f"{sum(fadr_vals) / len(fadr_vals):.2f}%" if fadr_vals else "N/A"
    avg_rr = f"{sum(rr_vals) / len(rr_vals):.2f}%" if rr_vals else "N/A"
    avg_lt = f"{sum(lt_vals) / len(lt_vals):.2f} h" if lt_vals else "N/A"
    avg_sla = f"{sum(sla_vals) / len(sla_vals):.2f}%" if sla_vals else "N/A"

    tables_html: list[str] = []
    for label, rows in results:
        key = label.split(":")[0].strip()
        headers = SECTION_HEADERS.get(key, [f"Col {i + 1}" for i in range(len(rows[0]) if rows else 0)])
        th = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
        tr_list = []
        for row in rows:
            tds = "".join(f"<td>{html.escape('—' if v is None else str(v))}</td>" for v in row)
            tr_list.append(f"<tr>{tds}</tr>")
        tables_html.append(
            f"<section><h2>{html.escape(label)}</h2>"
            f"<table><thead><tr>{th}</tr></thead><tbody>{''.join(tr_list)}</tbody></table></section>"
        )

    generated = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
    page = f"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="utf-8" />
<title>GHN Operations BI Dashboard (Local Trino Preview)</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; margin: 24px; color: #1f2937; background: #f8fafc; }}
  h1 {{ margin: 0 0 4px; color: #0f172a; }}
  .sub {{ color: #475569; font-size: 13px; margin-bottom: 20px; }}
  .cards {{ display: grid; grid-template-columns: repeat(5, 1fr); gap: 12px; margin-bottom: 24px; }}
  .card {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 14px 16px; }}
  .card .k {{ font-size: 12px; color: #64748b; text-transform: uppercase; letter-spacing: .04em; }}
  .card .v {{ font-size: 26px; font-weight: 700; color: #0f172a; margin-top: 6px; }}
  section {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 16px; margin-bottom: 16px; }}
  h2 {{ margin: 0 0 10px; font-size: 16px; color: #1e293b; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ text-align: left; padding: 7px 10px; border-bottom: 1px solid #e2e8f0; }}
  th {{ background: #f1f5f9; font-weight: 600; }}
  @media print {{ body {{ background: #fff; margin: 10px; }} section, .card {{ break-inside: avoid; }} }}
</style>
</head>
<body>
  <h1>GHN Logistics Operations BI Dashboard</h1>
  <div class="sub">Source: iceberg.ghn_analytics.delivery_kpis, shop_daily_kpis, route_kpis &amp; orders_masked (Zero Raw PII — Law 91/2025/QH15) &bull; Generated {generated}</div>
  <div class="cards">
    <div class="card"><div class="k">Total Orders</div><div class="v">{total_orders:,}</div></div>
    <div class="card"><div class="k">Avg FADR</div><div class="v">{avg_fadr}</div></div>
    <div class="card"><div class="k">Avg Return Rate</div><div class="v">{avg_rr}</div></div>
    <div class="card"><div class="k">Avg Lead Time</div><div class="v">{avg_lt}</div></div>
    <div class="card"><div class="k">Avg SLA Compliance</div><div class="v">{avg_sla}</div></div>
  </div>
  {''.join(tables_html)}
</body>
</html>
"""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(page, encoding="utf-8")
    return out_path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--export-dir",
        type=Path,
        help="optional directory to export each BI query result as CSV",
    )
    parser.add_argument(
        "--export-html",
        type=Path,
        help="optional path to render a print-ready HTML BI dashboard (Save as PDF in browser)",
    )
    args = parser.parse_args()

    mode = ensure_local_masked_view()
    print(f"[PASS] Ensured Trino iceberg.ghn_analytics.orders_masked ({mode})")

    queries = load_named_kpi_queries(ROOT / "quicksight" / "kpi_queries.sql")
    ok = True
    collected: list[tuple[str, list[list[Any]]]] = []

    for label, sql in queries:
        rows = execute_sql(sql)
        collected.append((label, rows))
        ok &= check(f"{label} returned rows", len(rows) > 0, f"rows={len(rows)}")
        for row in rows[:5]:
            print(f"    {row}")

        if label.startswith("KPI-1:") and rows:
            bad_fadr = [r for r in rows if r[5] is not None and not (0.0 <= float(r[5]) <= 100.0)]
            ok &= check("FADR bounds (0..100%)", len(bad_fadr) == 0, f"days={len(rows)}")
        elif label.startswith("KPI-2:") and rows:
            bad_rr = [r for r in rows if r[4] is not None and not (0.0 <= float(r[4]) <= 100.0)]
            ok &= check("Return Rate bounds (0..100%)", len(bad_rr) == 0, f"days={len(rows)}")
        elif label.startswith("KPI-5:") and rows:
            bad_sla = [r for r in rows if r[6] is not None and not (0.0 <= float(r[6]) <= 100.0)]
            ok &= check("Shop SLA Compliance bounds (0..100%)", len(bad_sla) == 0, f"shops={len(rows)}")
        elif label.startswith("KPI-6:") and rows:
            bad_sla = [r for r in rows if r[7] is not None and not (0.0 <= float(r[7]) <= 100.0)]
            ok &= check("Route SLA Compliance bounds (0..100%)", len(bad_sla) == 0, f"routes={len(rows)}")
        elif label.startswith("KPI-7:") and rows:
            bad_sla = [r for r in rows if r[5] is not None and not (0.0 <= float(r[5]) <= 100.0)]
            ok &= check("Service SLA Compliance bounds (0..100%)", len(bad_sla) == 0, f"segments={len(rows)}")

        leaks = [
            row
            for row in rows
            if any(
                isinstance(col, str) and RAW_PHONE_PATTERN.search(col)
                for col in row
            )
        ]
        if label.startswith("PRIVACY-CHECK:") or leaks:
            ok &= check(
                f"No unmasked 10-digit phone numbers in {label.split(':')[0]}",
                len(leaks) == 0,
                f"leaks={len(leaks)}",
            )

        if args.export_dir:
            slug = re.sub(r"[^a-z0-9]+", "_", label.split(":")[0].lower()).strip("_")
            out_path = _export_csv(args.export_dir, slug, rows)
            print(f"    exported -> {out_path}")

    if args.export_html:
        html_path = _export_html_dashboard(args.export_html, collected)
        print(f"[PASS] Exported printable BI dashboard HTML -> {html_path}")

    print(f"\nBI KPI verification {'PASSED' if ok else 'FAILED'}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
