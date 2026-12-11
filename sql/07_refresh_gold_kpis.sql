-- ============================================================================
-- Step 3 (Gold Layer): Idempotent Atomic MERGE into ghn_analytics.delivery_kpis
-- Computes daily operational KPIs (FADR, Return Rate, Lead Time, COD, Fees).
-- Contains zero PII columns (safe for BI / QuickSight direct access).
-- ============================================================================

MERGE INTO iceberg.ghn_analytics.delivery_kpis AS target
USING (
    WITH daily_counts AS (
        SELECT
            created_date,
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
            avg(CAST(lead_time_hours AS DOUBLE)) AS avg_lead_time_hours,
            COALESCE(sum(cod_amount), DECIMAL '0.00') AS total_cod_amount,
            COALESCE(sum(shipping_fee), DECIMAL '0.00') AS total_shipping_fee
        FROM iceberg.ghn_analytics.orders
        /* created_date_filter */
        GROUP BY created_date
    )
    SELECT
        created_date,
        total_orders,
        delivered_orders,
        first_attempt_delivered,
        first_attempt_completed,
        returned_orders,
        failed_orders,
        mature_cohort_orders,
        avg_lead_time_hours,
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
    FROM daily_counts
) AS source
ON target.created_date = source.created_date
WHEN MATCHED THEN
    UPDATE SET
        total_orders = source.total_orders,
        delivered_orders = source.delivered_orders,
        first_attempt_delivered = source.first_attempt_delivered,
        first_attempt_completed = source.first_attempt_completed,
        returned_orders = source.returned_orders,
        failed_orders = source.failed_orders,
        mature_cohort_orders = source.mature_cohort_orders,
        avg_lead_time_hours = source.avg_lead_time_hours,
        fadr_pct = source.fadr_pct,
        return_rate_pct = source.return_rate_pct,
        total_cod_amount = source.total_cod_amount,
        total_shipping_fee = source.total_shipping_fee,
        aggregated_at = source.aggregated_at
WHEN NOT MATCHED THEN
    INSERT (
        created_date,
        total_orders,
        delivered_orders,
        first_attempt_delivered,
        first_attempt_completed,
        returned_orders,
        failed_orders,
        mature_cohort_orders,
        avg_lead_time_hours,
        fadr_pct,
        return_rate_pct,
        total_cod_amount,
        total_shipping_fee,
        aggregated_at
    )
    VALUES (
        source.created_date,
        source.total_orders,
        source.delivered_orders,
        source.first_attempt_delivered,
        source.first_attempt_completed,
        source.returned_orders,
        source.failed_orders,
        source.mature_cohort_orders,
        source.avg_lead_time_hours,
        source.fadr_pct,
        source.return_rate_pct,
        source.total_cod_amount,
        source.total_shipping_fee,
        source.aggregated_at
    );

