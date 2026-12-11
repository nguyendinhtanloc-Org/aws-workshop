-- ============================================================================
-- GHN Logistics Analytics Platform: Iceberg Tables DDL (Amazon Athena Engine v3)
-- Target Catalog: AWS Glue Data Catalog (bronze_staging & ghn_analytics)
-- Replace ${LAKEHOUSE_BUCKET} with the BaseStack CuratedBucketName output when
-- running manually in Athena Console, or run scripts/init_lakehouse_local.py --env aws.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS bronze_staging
COMMENT 'GHN Logistics Data Lakehouse - Normalized Bronze Staging layer';

CREATE DATABASE IF NOT EXISTS ghn_analytics
COMMENT 'GHN Logistics Data Lakehouse - Silver and Gold layers';

-- ----------------------------------------------------------------------------
-- 0. Table: bronze_staging.normalized_orders (Typed Staging Input for MERGE)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze_staging.normalized_orders (
    event_id STRING,
    order_code STRING,
    client_order_code STRING,
    shop_id STRING,
    status STRING,
    event_type STRING,
    source STRING,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    delivered_at TIMESTAMP,
    created_date DATE,
    delivery_attempt INT,
    phase_rank INT,
    weight DECIMAL(12, 2),
    shipping_fee DECIMAL(12, 2),
    cod_amount DECIMAL(12, 2),
    lead_time_hours DECIMAL(8, 2),
    to_name STRING,
    to_phone STRING,
    to_address STRING,
    from_province_id INT,
    to_province_id INT,
    to_district_id INT,
    service_type_id INT,
    payment_type_id INT,
    raw_uri STRING,
    raw_sha256 STRING,
    ingest_time TIMESTAMP
)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/bronze_staging/normalized_orders/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 0b. Table: bronze_staging.quarantine_records (Bronze Data Quality Quarantine)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze_staging.quarantine_records (
    event_id STRING,
    order_code STRING,
    status STRING,
    source STRING,
    failed_rules STRING,
    error_detail STRING,
    ingest_time TIMESTAMP,
    quarantined_at TIMESTAMP,
    raw_sha256 STRING,
    raw_uri STRING
)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/bronze_staging/quarantine_records/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 1. Table: ghn_analytics.order_events (Silver Append-only Event Log)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ghn_analytics.order_events (
    order_code STRING,
    status STRING,
    updated_at TIMESTAMP,
    created_date DATE,
    event_id STRING,
    delivery_attempt INT,
    phase_rank INT,
    ingested_at TIMESTAMP,
    raw_uri STRING
)
PARTITIONED BY (created_date)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/order_events/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 2. Table: ghn_analytics.orders (Silver Current State Snapshot)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ghn_analytics.orders (
    order_code STRING,
    client_order_code STRING,
    shop_id STRING,
    status STRING,
    is_terminal BOOLEAN,
    delivery_attempt INT,
    phase_rank INT,
    created_at TIMESTAMP,
    created_date DATE,
    updated_at TIMESTAMP,
    delivered_at TIMESTAMP,
    weight DECIMAL(12, 2),
    shipping_fee DECIMAL(12, 2),
    cod_amount DECIMAL(12, 2),
    lead_time_hours DECIMAL(8, 2),
    to_name STRING,
    to_phone STRING,
    to_address STRING,
    is_redacted BOOLEAN,
    redacted_at TIMESTAMP,
    from_province_id INT,
    to_province_id INT,
    to_district_id INT,
    service_type_id INT,
    payment_type_id INT,
    ingested_at TIMESTAMP,
    raw_uri STRING
)
PARTITIONED BY (created_date, bucket(16, order_code))
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/orders/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 3. Table: ghn_analytics.delivery_kpis (Gold Daily Aggregated Logistics KPIs)
-- Contains zero PII columns (safe for BI / QuickSight direct access).
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ghn_analytics.delivery_kpis (
    created_date DATE,
    total_orders INT,
    delivered_orders INT,
    first_attempt_delivered INT,
    first_attempt_completed INT,
    returned_orders INT,
    failed_orders INT,
    mature_cohort_orders INT,
    avg_lead_time_hours DOUBLE,
    fadr_pct DOUBLE,
    return_rate_pct DOUBLE,
    total_cod_amount DECIMAL(14, 2),
    total_shipping_fee DECIMAL(14, 2),
    aggregated_at TIMESTAMP
)
PARTITIONED BY (created_date)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/delivery_kpis/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 4. Master Data Dimensions (Star Schema Enrichment - Zero PII)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ghn_analytics.dim_shops (
    shop_id STRING,
    shop_name STRING,
    category STRING,
    origin_province_id INT,
    tier STRING,
    is_live_sandbox BOOLEAN,
    updated_at TIMESTAMP
)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_shops/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

CREATE TABLE IF NOT EXISTS ghn_analytics.dim_provinces (
    province_id INT,
    province_name STRING,
    region STRING,
    updated_at TIMESTAMP
)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_provinces/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

CREATE TABLE IF NOT EXISTS ghn_analytics.dim_services (
    service_type_id INT,
    service_name STRING,
    sla_intra_region_hours DOUBLE,
    sla_inter_region_hours DOUBLE,
    updated_at TIMESTAMP
)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_services/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

-- ----------------------------------------------------------------------------
-- 5. Gold Data Marts (Multi-Shop & Multi-Route Analytics - Zero PII)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ghn_analytics.shop_daily_kpis (
    created_date DATE,
    shop_id STRING,
    shop_name STRING,
    category STRING,
    tier STRING,
    total_orders INT,
    delivered_orders INT,
    first_attempt_delivered INT,
    first_attempt_completed INT,
    returned_orders INT,
    failed_orders INT,
    mature_cohort_orders INT,
    sla_met_orders INT,
    sla_evaluated_orders INT,
    sla_compliance_pct DOUBLE,
    avg_lead_time_hours DOUBLE,
    fadr_pct DOUBLE,
    return_rate_pct DOUBLE,
    total_cod_amount DECIMAL(14, 2),
    total_shipping_fee DECIMAL(14, 2),
    aggregated_at TIMESTAMP
)
PARTITIONED BY (created_date)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/shop_daily_kpis/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);

CREATE TABLE IF NOT EXISTS ghn_analytics.route_kpis (
    created_date DATE,
    from_province_id INT,
    from_province_name STRING,
    from_region STRING,
    to_province_id INT,
    to_province_name STRING,
    to_region STRING,
    service_type_id INT,
    service_name STRING,
    is_inter_region BOOLEAN,
    total_orders INT,
    delivered_orders INT,
    returned_orders INT,
    sla_met_orders INT,
    sla_evaluated_orders INT,
    sla_compliance_pct DOUBLE,
    avg_lead_time_hours DOUBLE,
    fadr_pct DOUBLE,
    return_rate_pct DOUBLE,
    total_cod_amount DECIMAL(14, 2),
    total_shipping_fee DECIMAL(14, 2),
    aggregated_at TIMESTAMP
)
PARTITIONED BY (created_date)
LOCATION 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/route_kpis/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'PARQUET'
);
