-- ============================================================================
-- Gold Mart 1: Idempotent Atomic MERGE into ghn_analytics.shop_daily_kpis
-- Aggregates daily logistics KPIs & SLA compliance per Merchant Shop.
-- Contains zero PII columns (safe for BI / QuickSight direct access).
-- ============================================================================

MERGE INTO iceberg.ghn_analytics.shop_daily_kpis AS target
USING (
    WITH enriched_orders AS (
        SELECT
            o.created_date,
            COALESCE(NULLIF(TRIM(o.shop_id), ''), 'SHOP-DEFAULT') AS shop_id,
            COALESCE(sh.shop_name, 'Unknown Shop') AS shop_name,
            COALESCE(sh.category, 'General') AS category,
            COALESCE(sh.tier, 'Standard') AS tier,
            o.status,
            o.is_terminal,
            o.delivery_attempt,
            o.lead_time_hours,
            o.cod_amount,
            o.shipping_fee,
            CASE
                WHEN fp.region IS NOT NULL AND tp.region IS NOT NULL AND fp.region <> tp.region
                    THEN COALESCE(sv.sla_inter_region_hours, 72.0)
                ELSE COALESCE(sv.sla_intra_region_hours, 24.0)
            END AS sla_limit_hours
        FROM iceberg.ghn_analytics.orders o
        LEFT JOIN iceberg.ghn_analytics.dim_shops sh
            ON COALESCE(NULLIF(TRIM(o.shop_id), ''), 'SHOP-DEFAULT') = sh.shop_id
        LEFT JOIN iceberg.ghn_analytics.dim_provinces fp
            ON COALESCE(o.from_province_id, sh.origin_province_id) = fp.province_id
        LEFT JOIN iceberg.ghn_analytics.dim_provinces tp
            ON o.to_province_id = tp.province_id
        LEFT JOIN iceberg.ghn_analytics.dim_services sv
            ON COALESCE(o.service_type_id, 2) = sv.service_type_id
        WHERE 1 = 1
    ),
    shop_counts AS (
        SELECT
            created_date,
            shop_id,
            max(shop_name) AS shop_name,
            max(category) AS category,
            max(tier) AS tier,
            CAST(count(*) AS INTEGER) AS total_orders,
            CAST(count_if(status = 'delivered') AS INTEGER) AS delivered_orders,
            CAST(count_if(status = 'delivered' AND delivery_attempt = 1) AS INTEGER) AS first_attempt_delivered,
            CAST(
                count_if(
                    status = 'delivered'
                    OR delivery_attempt > 1
                    OR status IN (
                        'delivery_fail', 'failed', 'returned',
                        'waiting_to_return', 'return', 'return_transporting',
                        'return_sorting', 'returning', 'return_fail'
                    )
                ) AS INTEGER
            ) AS first_attempt_completed,
            CAST(count_if(status = 'returned') AS INTEGER) AS returned_orders,
            CAST(
                count_if(
                    status IN (
                        'delivery_fail', 'failed', 'exception',
                        'lost', 'damage', 'scrap', 'return_fail'
                    )
                ) AS INTEGER
            ) AS failed_orders,
            CAST(count_if(is_terminal) AS INTEGER) AS mature_cohort_orders,
            CAST(
                count_if(
                    status = 'delivered'
                    AND lead_time_hours IS NOT NULL
                    AND CAST(lead_time_hours AS DOUBLE) <= sla_limit_hours
                ) AS INTEGER
            ) AS sla_met_orders,
            CAST(
                count_if(status = 'delivered' AND lead_time_hours IS NOT NULL) AS INTEGER
            ) AS sla_evaluated_orders,
            avg(CAST(lead_time_hours AS DOUBLE)) AS avg_lead_time_hours,
            COALESCE(sum(cod_amount), DECIMAL '0.00') AS total_cod_amount,
            COALESCE(sum(shipping_fee), DECIMAL '0.00') AS total_shipping_fee
        FROM enriched_orders
        GROUP BY created_date, shop_id
    )
    SELECT
        created_date,
        shop_id,
        shop_name,
        category,
        tier,
        total_orders,
        delivered_orders,
        first_attempt_delivered,
        first_attempt_completed,
        returned_orders,
        failed_orders,
        mature_cohort_orders,
        sla_met_orders,
        sla_evaluated_orders,
        round(
            100.0 * CAST(sla_met_orders AS DOUBLE)
            / NULLIF(CAST(sla_evaluated_orders AS DOUBLE), 0.0),
            2
        ) AS sla_compliance_pct,
        round(avg_lead_time_hours, 2) AS avg_lead_time_hours,
        round(
            100.0 * CAST(first_attempt_delivered AS DOUBLE)
            / NULLIF(CAST(first_attempt_completed AS DOUBLE), 0.0),
            2
        ) AS fadr_pct,
        round(
            100.0 * CAST(returned_orders AS DOUBLE)
            / NULLIF(CAST(mature_cohort_orders AS DOUBLE), 0.0),
            2
        ) AS return_rate_pct,
        total_cod_amount,
        total_shipping_fee,
        current_timestamp AS aggregated_at
    FROM shop_counts
) AS source
ON target.created_date = source.created_date
   AND target.shop_id = source.shop_id
WHEN MATCHED THEN
    UPDATE SET
        shop_name = source.shop_name,
        category = source.category,
        tier = source.tier,
        total_orders = source.total_orders,
        delivered_orders = source.delivered_orders,
        first_attempt_delivered = source.first_attempt_delivered,
        first_attempt_completed = source.first_attempt_completed,
        returned_orders = source.returned_orders,
        failed_orders = source.failed_orders,
        mature_cohort_orders = source.mature_cohort_orders,
        sla_met_orders = source.sla_met_orders,
        sla_evaluated_orders = source.sla_evaluated_orders,
        sla_compliance_pct = source.sla_compliance_pct,
        avg_lead_time_hours = source.avg_lead_time_hours,
        fadr_pct = source.fadr_pct,
        return_rate_pct = source.return_rate_pct,
        total_cod_amount = source.total_cod_amount,
        total_shipping_fee = source.total_shipping_fee,
        aggregated_at = source.aggregated_at
WHEN NOT MATCHED THEN
    INSERT (
        created_date, shop_id, shop_name, category, tier,
        total_orders, delivered_orders, first_attempt_delivered, first_attempt_completed,
        returned_orders, failed_orders, mature_cohort_orders,
        sla_met_orders, sla_evaluated_orders, sla_compliance_pct,
        avg_lead_time_hours, fadr_pct, return_rate_pct,
        total_cod_amount, total_shipping_fee, aggregated_at
    )
    VALUES (
        source.created_date, source.shop_id, source.shop_name, source.category, source.tier,
        source.total_orders, source.delivered_orders, source.first_attempt_delivered, source.first_attempt_completed,
        source.returned_orders, source.failed_orders, source.mature_cohort_orders,
        source.sla_met_orders, source.sla_evaluated_orders, source.sla_compliance_pct,
        source.avg_lead_time_hours, source.fadr_pct, source.return_rate_pct,
        source.total_cod_amount, source.total_shipping_fee, source.aggregated_at
    );
