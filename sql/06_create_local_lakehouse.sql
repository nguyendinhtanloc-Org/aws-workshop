-- Local Trino Iceberg schemas and tables. Safe to run repeatedly through Trino.
CREATE SCHEMA IF NOT EXISTS iceberg.bronze_staging;
CREATE SCHEMA IF NOT EXISTS iceberg.ghn_analytics;

CREATE TABLE IF NOT EXISTS iceberg.bronze_staging.normalized_orders (
    event_id varchar,
    order_code varchar,
    client_order_code varchar,
    shop_id varchar,
    status varchar,
    event_type varchar,
    source varchar,
    created_at timestamp(6) with time zone,
    updated_at timestamp(6) with time zone,
    delivered_at timestamp(6) with time zone,
    created_date date,
    delivery_attempt integer,
    phase_rank integer,
    weight decimal(12, 2),
    shipping_fee decimal(12, 2),
    cod_amount decimal(12, 2),
    lead_time_hours decimal(8, 2),
    to_name varchar,
    to_phone varchar,
    to_address varchar,
    from_province_id integer,
    to_province_id integer,
    to_district_id integer,
    service_type_id integer,
    payment_type_id integer,
    raw_uri varchar,
    raw_sha256 varchar,
    ingest_time timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/bronze_staging/normalized_orders/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.bronze_staging.quarantine_records (
    event_id varchar,
    order_code varchar,
    status varchar,
    source varchar,
    failed_rules varchar,
    error_detail varchar,
    ingest_time timestamp(6) with time zone,
    quarantined_at timestamp(6) with time zone,
    raw_sha256 varchar,
    raw_uri varchar
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/bronze_staging/quarantine_records/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.order_events (
    order_code varchar,
    status varchar,
    updated_at timestamp(6) with time zone,
    created_date date,
    event_id varchar,
    delivery_attempt integer,
    phase_rank integer,
    ingested_at timestamp(6) with time zone,
    raw_uri varchar
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/order_events/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.orders (
    order_code varchar,
    client_order_code varchar,
    shop_id varchar,
    status varchar,
    is_terminal boolean,
    delivery_attempt integer,
    phase_rank integer,
    created_at timestamp(6) with time zone,
    created_date date,
    updated_at timestamp(6) with time zone,
    delivered_at timestamp(6) with time zone,
    weight decimal(12, 2),
    shipping_fee decimal(12, 2),
    cod_amount decimal(12, 2),
    lead_time_hours decimal(8, 2),
    to_name varchar,
    to_phone varchar,
    to_address varchar,
    is_redacted boolean,
    redacted_at timestamp(6) with time zone,
    from_province_id integer,
    to_province_id integer,
    to_district_id integer,
    service_type_id integer,
    payment_type_id integer,
    ingested_at timestamp(6) with time zone,
    raw_uri varchar
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/orders/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.delivery_kpis (
    created_date date,
    total_orders integer,
    delivered_orders integer,
    first_attempt_delivered integer,
    first_attempt_completed integer,
    returned_orders integer,
    failed_orders integer,
    mature_cohort_orders integer,
    avg_lead_time_hours double,
    fadr_pct double,
    return_rate_pct double,
    total_cod_amount decimal(14, 2),
    total_shipping_fee decimal(14, 2),
    aggregated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/delivery_kpis/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.dim_shops (
    shop_id varchar,
    shop_name varchar,
    category varchar,
    origin_province_id integer,
    tier varchar,
    is_live_sandbox boolean,
    updated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_shops/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.dim_provinces (
    province_id integer,
    province_name varchar,
    region varchar,
    updated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_provinces/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.dim_services (
    service_type_id integer,
    service_name varchar,
    sla_intra_region_hours double,
    sla_inter_region_hours double,
    updated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/dim_services/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.shop_daily_kpis (
    created_date date,
    shop_id varchar,
    shop_name varchar,
    category varchar,
    tier varchar,
    total_orders integer,
    delivered_orders integer,
    first_attempt_delivered integer,
    first_attempt_completed integer,
    returned_orders integer,
    failed_orders integer,
    mature_cohort_orders integer,
    sla_met_orders integer,
    sla_evaluated_orders integer,
    sla_compliance_pct double,
    avg_lead_time_hours double,
    fadr_pct double,
    return_rate_pct double,
    total_cod_amount decimal(14, 2),
    total_shipping_fee decimal(14, 2),
    aggregated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/shop_daily_kpis/', format = 'PARQUET', format_version = 2);

CREATE TABLE IF NOT EXISTS iceberg.ghn_analytics.route_kpis (
    created_date date,
    from_province_id integer,
    from_province_name varchar,
    from_region varchar,
    to_province_id integer,
    to_province_name varchar,
    to_region varchar,
    service_type_id integer,
    service_name varchar,
    is_inter_region boolean,
    total_orders integer,
    delivered_orders integer,
    returned_orders integer,
    sla_met_orders integer,
    sla_evaluated_orders integer,
    sla_compliance_pct double,
    avg_lead_time_hours double,
    fadr_pct double,
    return_rate_pct double,
    total_cod_amount decimal(14, 2),
    total_shipping_fee decimal(14, 2),
    aggregated_at timestamp(6) with time zone
) WITH (location = 's3://${LAKEHOUSE_BUCKET}/iceberg/ghn_analytics/route_kpis/', format = 'PARQUET', format_version = 2);
