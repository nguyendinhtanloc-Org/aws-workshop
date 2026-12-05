-- ============================================================================
-- GHN Enterprise Data Lakehouse — BI / Amazon QuickSight KPI Queries (Member 5)
-- Compatible with Amazon Athena Engine v3 (ghn_analytics.*) and local Trino
-- (prefix ghn_analytics. with iceberg.ghn_analytics.).
--
-- Privacy contract (Law 91/2025/QH15):
--   ALL BI visuals read ONLY from Gold tables (delivery_kpis, shop_daily_kpis,
--   route_kpis — zero PII) and ghn_analytics.orders_masked. Never query raw PII.
-- ============================================================================

-- KPI-1: Daily Order Volume & First-Attempt Delivery Rate (FADR %)
SELECT
    created_date,
    total_orders,
    delivered_orders,
    first_attempt_delivered,
    first_attempt_completed,
    fadr_pct
FROM ghn_analytics.delivery_kpis
ORDER BY created_date DESC;

-- KPI-2: Mature Cohort Return Rate (%) & Failed Orders
SELECT
    created_date,
    returned_orders,
    failed_orders,
    mature_cohort_orders,
    return_rate_pct
FROM ghn_analytics.delivery_kpis
ORDER BY created_date DESC;

-- KPI-3: Average Pick-to-Delivery Lead Time (Hours)
SELECT
    created_date,
    delivered_orders,
    ROUND(avg_lead_time_hours, 2) AS avg_lead_time_hours
FROM ghn_analytics.delivery_kpis
ORDER BY created_date DESC;

-- KPI-4: Shipping Fee & COD Revenue Breakdown by Destination Province (No Raw PII)
SELECT
    created_date,
    to_province_id,
    COUNT(*) AS total_orders,
    COUNT_IF(status = 'delivered') AS delivered_orders,
    COUNT_IF(status = 'returned') AS returned_orders,
    COALESCE(SUM(shipping_fee), DECIMAL '0.00') AS total_shipping_fee,
    COALESCE(SUM(cod_amount), DECIMAL '0.00') AS total_cod_amount,
    ROUND(AVG(CAST(lead_time_hours AS DOUBLE)), 2) AS avg_lead_time_hours
FROM ghn_analytics.orders_masked
GROUP BY created_date, to_province_id
ORDER BY created_date DESC, total_orders DESC;

-- KPI-5: Merchant Shop Leaderboard — Volume, FADR, Return Rate, SLA Compliance & COD
SELECT
    shop_id,
    MAX(shop_name) AS shop_name,
    MAX(category) AS category,
    SUM(total_orders) AS total_orders,
    ROUND(100.0 * SUM(first_attempt_delivered) / NULLIF(SUM(first_attempt_completed), 0), 2) AS fadr_pct,
    ROUND(100.0 * SUM(returned_orders) / NULLIF(SUM(mature_cohort_orders), 0), 2) AS return_rate_pct,
    ROUND(100.0 * SUM(sla_met_orders) / NULLIF(SUM(sla_evaluated_orders), 0), 2) AS sla_compliance_pct,
    COALESCE(SUM(total_cod_amount), DECIMAL '0.00') AS total_cod_amount,
    COALESCE(SUM(total_shipping_fee), DECIMAL '0.00') AS total_shipping_fee
FROM ghn_analytics.shop_daily_kpis
GROUP BY shop_id
ORDER BY total_orders DESC;

-- KPI-6: Route Performance Heatmap — Origin -> Destination Province & Region
SELECT
    from_province_name,
    from_region,
    to_province_name,
    to_region,
    is_inter_region,
    SUM(total_orders) AS total_orders,
    ROUND(AVG(avg_lead_time_hours), 2) AS avg_lead_time_hours,
    ROUND(100.0 * SUM(sla_met_orders) / NULLIF(SUM(sla_evaluated_orders), 0), 2) AS sla_compliance_pct,
    ROUND(100.0 * SUM(returned_orders) / NULLIF(SUM(total_orders), 0), 2) AS return_rate_pct
FROM ghn_analytics.route_kpis
GROUP BY from_province_name, from_region, to_province_name, to_region, is_inter_region
ORDER BY total_orders DESC
LIMIT 20;

-- KPI-7: SLA Compliance & Lead Time by Shipping Service Type (Intra vs Inter-Region)
SELECT
    service_type_id,
    MAX(service_name) AS service_name,
    is_inter_region,
    SUM(total_orders) AS total_orders,
    ROUND(AVG(avg_lead_time_hours), 2) AS avg_lead_time_hours,
    ROUND(100.0 * SUM(sla_met_orders) / NULLIF(SUM(sla_evaluated_orders), 0), 2) AS sla_compliance_pct,
    COALESCE(SUM(total_shipping_fee), DECIMAL '0.00') AS total_shipping_fee
FROM ghn_analytics.route_kpis
GROUP BY service_type_id, is_inter_region
ORDER BY service_type_id, is_inter_region;

-- PRIVACY-CHECK: Masked BI sample inspection (only masked recipient fields)
SELECT
    order_code,
    created_date,
    status,
    delivery_attempt,
    to_province_id,
    to_name_masked,
    to_phone_masked,
    shipping_fee,
    cod_amount
FROM ghn_analytics.orders_masked
ORDER BY created_date DESC, order_code
LIMIT 10;
