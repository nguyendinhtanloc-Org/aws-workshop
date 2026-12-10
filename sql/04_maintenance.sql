-- ============================================================================
-- Step 3: Iceberg Table Maintenance (Scheduled Daily at 02:00 AM ICT / 19:00 UTC)
-- Prunes bronze_staging (> 7 days), optimizes file sizes (bin-pack) and
-- expires historical snapshots (VACUUM) across Staging, Silver, and Gold tables.
-- ============================================================================

-- [AWS Athena Engine v3 Syntax]
-- 1. Prune rolling buffers:
--    - bronze_staging.normalized_orders > 7 days
--    - bronze_staging.quarantine_records > 30 days
--    (Raw S3 retains immutable JSON in Glacier for 365 days)
DELETE FROM bronze_staging.normalized_orders
WHERE ingest_time < current_timestamp - INTERVAL '7' DAY;

DELETE FROM bronze_staging.quarantine_records
WHERE ingest_time < current_timestamp - INTERVAL '30' DAY;

-- 2. Bin-pack compaction (OPTIMIZE) for Staging, Quarantine, Silver, and Gold tables
OPTIMIZE bronze_staging.normalized_orders REWRITE DATA USING BIN_PACK;
OPTIMIZE bronze_staging.quarantine_records REWRITE DATA USING BIN_PACK;
OPTIMIZE ghn_analytics.orders REWRITE DATA USING BIN_PACK;
OPTIMIZE ghn_analytics.order_events REWRITE DATA USING BIN_PACK;
OPTIMIZE ghn_analytics.delivery_kpis REWRITE DATA USING BIN_PACK;
OPTIMIZE ghn_analytics.shop_daily_kpis REWRITE DATA USING BIN_PACK;
OPTIMIZE ghn_analytics.route_kpis REWRITE DATA USING BIN_PACK;

-- 3. Vacuum expired snapshots older than 7 days
VACUUM bronze_staging.normalized_orders;
VACUUM bronze_staging.quarantine_records;
VACUUM ghn_analytics.orders;
VACUUM ghn_analytics.order_events;
VACUUM ghn_analytics.delivery_kpis;
VACUUM ghn_analytics.shop_daily_kpis;
VACUUM ghn_analytics.route_kpis;

-- [Local Trino 435 Docker Harness Equivalent]
-- DELETE FROM iceberg.bronze_staging.normalized_orders WHERE ingest_time < current_timestamp - INTERVAL '7' DAY;
-- DELETE FROM iceberg.bronze_staging.quarantine_records WHERE ingest_time < current_timestamp - INTERVAL '30' DAY;
-- ALTER TABLE iceberg.bronze_staging.normalized_orders EXECUTE optimize;
-- ALTER TABLE iceberg.bronze_staging.quarantine_records EXECUTE optimize;
-- ALTER TABLE iceberg.ghn_analytics.orders EXECUTE optimize;
-- ALTER TABLE iceberg.ghn_analytics.order_events EXECUTE optimize;
-- ALTER TABLE iceberg.ghn_analytics.delivery_kpis EXECUTE optimize;
-- ALTER TABLE iceberg.ghn_analytics.shop_daily_kpis EXECUTE optimize;
-- ALTER TABLE iceberg.ghn_analytics.route_kpis EXECUTE optimize;
-- ALTER TABLE iceberg.bronze_staging.normalized_orders EXECUTE expire_snapshots(retention_threshold => '7d');
-- ALTER TABLE iceberg.ghn_analytics.orders EXECUTE expire_snapshots(retention_threshold => '7d');
-- ALTER TABLE iceberg.ghn_analytics.order_events EXECUTE expire_snapshots(retention_threshold => '7d');
-- ALTER TABLE iceberg.ghn_analytics.delivery_kpis EXECUTE expire_snapshots(retention_threshold => '7d');
-- ALTER TABLE iceberg.ghn_analytics.shop_daily_kpis EXECUTE expire_snapshots(retention_threshold => '7d');
-- ALTER TABLE iceberg.ghn_analytics.route_kpis EXECUTE expire_snapshots(retention_threshold => '7d');
