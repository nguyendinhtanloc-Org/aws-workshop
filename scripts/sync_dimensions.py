#!/usr/bin/env python3
"""Sync Star Schema master-data dimensions (dim_shops, dim_provinces, dim_services).

Supports both local Trino Iceberg (`--target local`) and AWS Athena (`--target athena`).
Optionally pulls live provinces from the GHN Master Data API when `--live-ghn` is set.
All writes use idempotent Iceberg MERGE statements so repeated runs never duplicate rows.
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.util
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

with contextlib.suppress(ImportError):
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")

from shared.trino_client import execute_sql  # noqa: E402

# Curated multi-category merchant catalog (8 realistic e-commerce shops + default fallback).
DEFAULT_SHOPS: tuple[dict[str, Any], ...] = (
    {
        "shop_id": "SHOP-HCM-FASHION",
        "shop_name": "Saigon Urban Fashion",
        "category": "Fashion",
        "origin_province_id": 202,
        "tier": "Enterprise",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-HN-TECH",
        "shop_name": "Hanoi Digital Hub",
        "category": "Electronics",
        "origin_province_id": 201,
        "tier": "Enterprise",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-HCM-BEAUTY",
        "shop_name": "Mekong Glow Cosmetics",
        "category": "Cosmetics",
        "origin_province_id": 202,
        "tier": "Growth",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-DN-HOME",
        "shop_name": "Danang Home & Living",
        "category": "Home & Living",
        "origin_province_id": 203,
        "tier": "Growth",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-BD-SPORTS",
        "shop_name": "Binh Duong Active Gear",
        "category": "Sports",
        "origin_province_id": 205,
        "tier": "Growth",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-HN-BOOKS",
        "shop_name": "Thang Long Books & Stationery",
        "category": "Books & Stationery",
        "origin_province_id": 201,
        "tier": "Standard",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-CT-FOOD",
        "shop_name": "Can Tho Specialty Pantry",
        "category": "Dry Food",
        "origin_province_id": 220,
        "tier": "Standard",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-HCM-BABY",
        "shop_name": "Lotus Baby & Mom",
        "category": "Baby & Mom",
        "origin_province_id": 202,
        "tier": "Growth",
        "is_live_sandbox": False,
    },
    {
        "shop_id": "SHOP-DEFAULT",
        "shop_name": "Default Merchant",
        "category": "General",
        "origin_province_id": 202,
        "tier": "Standard",
        "is_live_sandbox": False,
    },
)

# Real GHN Master Data province IDs covering North, Central, and South Vietnam.
DEFAULT_PROVINCES: tuple[dict[str, Any], ...] = (
    {"province_id": 201, "province_name": "Hà Nội", "region": "North"},
    {"province_id": 224, "province_name": "Hải Phòng", "region": "North"},
    {"province_id": 203, "province_name": "Đà Nẵng", "region": "Central"},
    {"province_id": 207, "province_name": "Gia Lai", "region": "Central"},
    {"province_id": 208, "province_name": "Khánh Hòa", "region": "Central"},
    {"province_id": 209, "province_name": "Lâm Đồng", "region": "Central"},
    {"province_id": 210, "province_name": "Đắk Lắk", "region": "Central"},
    {"province_id": 202, "province_name": "Hồ Chí Minh", "region": "South"},
    {"province_id": 204, "province_name": "Đồng Nai", "region": "South"},
    {"province_id": 205, "province_name": "Bình Dương", "region": "South"},
    {"province_id": 206, "province_name": "Bà Rịa - Vũng Tàu", "region": "South"},
    {"province_id": 220, "province_name": "Cần Thơ", "region": "South"},
)

# GHN service types with realistic intra-region vs inter-region SLA hours.
DEFAULT_SERVICES: tuple[dict[str, Any], ...] = (
    {
        "service_type_id": 1,
        "service_name": "Express",
        "sla_intra_region_hours": 12.0,
        "sla_inter_region_hours": 48.0,
    },
    {
        "service_type_id": 2,
        "service_name": "E-Commerce Standard",
        "sla_intra_region_hours": 24.0,
        "sla_inter_region_hours": 72.0,
    },
    {
        "service_type_id": 5,
        "service_name": "Heavy / Bulky Cargo",
        "sla_intra_region_hours": 36.0,
        "sla_inter_region_hours": 96.0,
    },
)

REGION_ID_MAP: dict[int, str] = {
    1: "North",
    2: "Central",
    3: "South",
}


def _q(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def classify_region(
    province_id: int,
    province_name: str = "",
    region_id: int | None = None,
) -> str:
    """Classify a GHN province into North, Central, or South Vietnam."""
    if region_id in REGION_ID_MAP:
        return REGION_ID_MAP[region_id]
    known = {int(p["province_id"]): str(p["region"]) for p in DEFAULT_PROVINCES}
    if province_id in known:
        return known[province_id]
    lowered = province_name.lower()
    if any(tok in lowered for tok in ("hà nội", "hải phòng", "bắc", "quảng ninh", "thái nguyên")):
        return "North"
    if any(tok in lowered for tok in ("đà nẵng", "huế", "khánh hòa", "nghệ an", "gia lai", "đắk")):
        return "Central"
    return "South"


def build_shop_rows(live_shop_id: str | None = None) -> list[dict[str, Any]]:
    """Return the curated shop dimension rows, optionally including the live GHN sandbox shop."""
    rows = [dict(shop) for shop in DEFAULT_SHOPS]
    cleaned = (live_shop_id or "").strip()
    if cleaned and all(r["shop_id"] != cleaned for r in rows):
        rows.append(
            {
                "shop_id": cleaned,
                "shop_name": "GHN Live Sandbox Shop",
                "category": "Live Sandbox",
                "origin_province_id": 202,
                "tier": "Sandbox",
                "is_live_sandbox": True,
            }
        )
    return rows


def fetch_live_ghn_provinces() -> list[dict[str, Any]]:
    """Pull Vietnam provinces from the GHN Master Data API using GhnClient."""
    token = os.environ.get("GHN_API_TOKEN", "").strip()
    if not token:
        raise RuntimeError("GHN_API_TOKEN is required when --live-ghn is enabled")
    base_url = os.environ.get("GHN_BASE_URL", "https://dev-online-gateway.ghn.vn")
    shop_id = os.environ.get("GHN_SHOP_ID", "")

    spec = importlib.util.spec_from_file_location(
        "_ghn_client_dim",
        ROOT / "src" / "lambda" / "ingestor" / "ghn_client.py",
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load ghn_client module")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    client = mod.GhnClient(token=token, base_url=base_url, shop_id=shop_id)
    raw_rows = client.fetch_provinces()
    provinces: list[dict[str, Any]] = []
    seen: set[int] = set()
    for row in raw_rows:
        pid = row.get("ProvinceID")
        name = str(row.get("ProvinceName") or "").strip()
        if pid is None or not name:
            continue
        pid_int = int(pid)
        if pid_int in seen:
            continue
        seen.add(pid_int)
        rid = row.get("RegionID")
        region = classify_region(pid_int, name, int(rid) if rid is not None else None)
        provinces.append({"province_id": pid_int, "province_name": name, "region": region})
    return provinces


def build_dim_shops_merge(
    shops: list[dict[str, Any]],
    *,
    catalog_prefix: str = "iceberg.",
) -> str:
    tuples = ",\n        ".join(
        f"({_q(s['shop_id'])}, {_q(s['shop_name'])}, {_q(s['category'])}, "
        f"{_q(int(s['origin_province_id']))}, {_q(s['tier'])}, {_q(bool(s['is_live_sandbox']))})"
        for s in shops
    )
    return f"""
MERGE INTO {catalog_prefix}ghn_analytics.dim_shops AS target
USING (
    VALUES
        {tuples}
) AS source (shop_id, shop_name, category, origin_province_id, tier, is_live_sandbox)
ON target.shop_id = source.shop_id
WHEN MATCHED THEN
    UPDATE SET
        shop_name = source.shop_name,
        category = source.category,
        origin_province_id = source.origin_province_id,
        tier = source.tier,
        is_live_sandbox = source.is_live_sandbox,
        updated_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (shop_id, shop_name, category, origin_province_id, tier, is_live_sandbox, updated_at)
    VALUES (
        source.shop_id, source.shop_name, source.category,
        source.origin_province_id, source.tier, source.is_live_sandbox, current_timestamp
    )
""".strip()


def build_dim_provinces_merge(
    provinces: list[dict[str, Any]],
    *,
    catalog_prefix: str = "iceberg.",
) -> str:
    tuples = ",\n        ".join(
        f"({_q(int(p['province_id']))}, {_q(p['province_name'])}, {_q(p['region'])})"
        for p in provinces
    )
    return f"""
MERGE INTO {catalog_prefix}ghn_analytics.dim_provinces AS target
USING (
    VALUES
        {tuples}
) AS source (province_id, province_name, region)
ON target.province_id = source.province_id
WHEN MATCHED THEN
    UPDATE SET
        province_name = source.province_name,
        region = source.region,
        updated_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (province_id, province_name, region, updated_at)
    VALUES (source.province_id, source.province_name, source.region, current_timestamp)
""".strip()


def build_dim_services_merge(
    services: list[dict[str, Any]],
    *,
    catalog_prefix: str = "iceberg.",
) -> str:
    tuples = ",\n        ".join(
        f"({_q(int(sv['service_type_id']))}, {_q(sv['service_name'])}, "
        f"CAST({_q(float(sv['sla_intra_region_hours']))} AS DOUBLE), "
        f"CAST({_q(float(sv['sla_inter_region_hours']))} AS DOUBLE))"
        for sv in services
    )
    return f"""
MERGE INTO {catalog_prefix}ghn_analytics.dim_services AS target
USING (
    VALUES
        {tuples}
) AS source (service_type_id, service_name, sla_intra_region_hours, sla_inter_region_hours)
ON target.service_type_id = source.service_type_id
WHEN MATCHED THEN
    UPDATE SET
        service_name = source.service_name,
        sla_intra_region_hours = source.sla_intra_region_hours,
        sla_inter_region_hours = source.sla_inter_region_hours,
        updated_at = current_timestamp
WHEN NOT MATCHED THEN
    INSERT (service_type_id, service_name, sla_intra_region_hours, sla_inter_region_hours, updated_at)
    VALUES (
        source.service_type_id, source.service_name,
        source.sla_intra_region_hours, source.sla_inter_region_hours, current_timestamp
    )
""".strip()


def _make_athena_executor(workgroup: str) -> Callable[[str], list[list[Any]]]:
    import boto3

    athena = boto3.client("athena")

    def _run(sql: str) -> list[list[Any]]:
        resp = athena.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": "ghn_analytics"},
            WorkGroup=workgroup,
        )
        qid = str(resp["QueryExecutionId"])
        while True:
            status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
            state = str(status["State"])
            if state == "SUCCEEDED":
                return []
            if state in ("FAILED", "CANCELLED"):
                reason = status.get("StateChangeReason", "unknown Athena failure")
                raise RuntimeError(f"Athena query {qid} {state}: {reason}")
            time.sleep(1.0)

    return _run


def sync_all(
    *,
    target: str = "local",
    workgroup: str = "ghn-analytics",
    live_ghn: bool = False,
    live_shop_id: str | None = None,
    executor: Callable[[str], list[list[Any]]] | None = None,
) -> dict[str, int]:
    """Upsert all 3 dimension tables and return synced row counts."""
    catalog_prefix = "iceberg." if target == "local" else ""
    run_sql = executor or (execute_sql if target == "local" else _make_athena_executor(workgroup))

    shops = build_shop_rows(live_shop_id=live_shop_id or os.environ.get("GHN_SHOP_ID"))
    provinces = fetch_live_ghn_provinces() if live_ghn else [dict(p) for p in DEFAULT_PROVINCES]
    services = [dict(sv) for sv in DEFAULT_SERVICES]

    run_sql(build_dim_shops_merge(shops, catalog_prefix=catalog_prefix))
    # Batch provinces in chunks of 40 so live GHN (63 provinces) stays well below SQL query limits.
    for start in range(0, len(provinces), 40):
        run_sql(build_dim_provinces_merge(provinces[start : start + 40], catalog_prefix=catalog_prefix))
    run_sql(build_dim_services_merge(services, catalog_prefix=catalog_prefix))

    return {
        "dim_shops": len(shops),
        "dim_provinces": len(provinces),
        "dim_services": len(services),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--target",
        choices=("local", "athena"),
        default="local",
        help="Execution engine: local Trino (default) or AWS Athena",
    )
    parser.add_argument(
        "--workgroup",
        default=os.environ.get("ATHENA_WORKGROUP", "ghn-analytics"),
        help="Athena WorkGroup when --target athena",
    )
    parser.add_argument(
        "--live-ghn",
        action="store_true",
        help="Fetch Vietnam provinces directly from GHN Master Data API instead of built-in catalog",
    )
    parser.add_argument(
        "--live-shop-id",
        default=None,
        help="Optional GHN live sandbox ShopID to register in dim_shops (defaults to GHN_SHOP_ID env)",
    )
    args = parser.parse_args()

    counts = sync_all(
        target=args.target,
        workgroup=args.workgroup,
        live_ghn=args.live_ghn,
        live_shop_id=args.live_shop_id,
    )
    print(
        "[PASS] Synced Star Schema dimensions "
        f"(target={args.target}, live_ghn={args.live_ghn}): "
        f"dim_shops={counts['dim_shops']}, "
        f"dim_provinces={counts['dim_provinces']}, "
        f"dim_services={counts['dim_services']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

