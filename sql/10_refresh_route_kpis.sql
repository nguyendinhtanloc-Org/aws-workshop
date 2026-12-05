-- ============================================================================
-- Gold Mart 2: Idempotent Atomic MERGE into ghn_analytics.route_kpis
-- Aggregates daily logistics KPIs & SLA compliance per Origin -> Dest Route & Service.
-- Contains zero PII columns (safe for BI / QuickSight direct access).
-- ============================================================================

MERGE INTO iceberg.ghn_analytics.route_kpis AS target
USING (
    WITH enriched_routes AS (
        SELECT
            o.created_date,
            COALESCE(o.from_province_id, sh.origin_province_id, 0) AS from_province_id,
            COALESCE(fp.province_name, 'Unknown') AS from_province_name,
            COALESCE(fp.region, 'Unknown') AS from_region,
            COALESCE(o.to_province_id, 0) AS to_province_id,
            COALESCE(tp.province_name, 'Unknown') AS to_province_name,
            COALESCE(tp.region, 'Unknown') AS to_region,
            COALESCE(o.service_type_id, 2) AS service_type_id,
            COALESCE(sv.service_name, 'E-Commerce Standard') AS service_name,
            (fp.region IS NOT NULL AND tp.region IS NOT NULL AND fp.region <> tp.region) AS is_inter_region,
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
            ON COALESCE(o.from_province_id, sh.origin_province_id, 0) = fp.province_id
        LEFT JOIN iceberg.ghn_analytics.dim_provinces tp
            ON COALESCE(o.to_province_id, 0) = tp.province_id
        LEFT JOIN iceberg.ghn_analytics.dim_services sv
            ON COALESCE(o.service_type_id, 2) = sv.service_type_id
        WHERE 1 = 1
    ),
    route_counts AS (
        SELECT
            created_date,
            from_province_id,
            max(from_province_name) AS from_province_name,
            max(from_region) AS from_region,
            to_province_id,
            max(to_province_name) AS to_province_name,
            max(to_region) AS to_region,
            service_type_id,
            max(service_name) AS service_name,
            bool_or(is_inter_region) AS is_inter_region,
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
        FROM enriched_routes
        GROUP BY created_date, from_province_id, to_province_id, service_type_id
    )
    SELECT
        created_date,
        from_province_id,
        from_province_name,
        from_region,
        to_province_id,
        to_province_name,
        to_region,
        service_type_id,
        service_name,
        is_inter_region,
        total_orders,
        delivered_orders,
        returned_orders,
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
    FROM route_counts
) AS source
ON target.created_date = source.created_date
   AND target.from_province_id = source.from_province_id
   AND target.to_province_id = source.to_province_id
   AND target.service_type_id = source.service_type_id
WHEN MATCHED THEN
    UPDATE SET
        from_province_name = source.from_province_name,
        from_region = source.from_region,
        to_province_name = source.to_province_name,
        to_region = source.to_region,
        service_name = source.service_name,
        is_inter_region = source.is_inter_region,
        total_orders = source.total_orders,
        delivered_orders = source.delivered_orders,
        returned_orders = source.returned_orders,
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
        created_date, from_province_id, from_province_name, from_region,
        to_province_id, to_province_name, to_region,
        service_type_id, service_name, is_inter_region,
        total_orders, delivered_orders, returned_orders,
        sla_met_orders, sla_evaluated_orders, sla_compliance_pct,
        avg_lead_time_hours, fadr_pct, return_rate_pct,
        total_cod_amount, total_shipping_fee, aggregated_at
    )
    VALUES (
        source.created_date, source.from_province_id, source.from_province_name, source.from_region,
        source.to_province_id, source.to_province_name, source.to_region,
        source.service_type_id, source.service_name, source.is_inter_region,
        source.total_orders, source.delivered_orders, source.returned_orders,
        source.sla_met_orders, source.sla_evaluated_orders, source.sla_compliance_pct,
        source.avg_lead_time_hours, source.fadr_pct, source.return_rate_pct,
        source.total_cod_amount, source.total_shipping_fee, source.aggregated_at
    );
