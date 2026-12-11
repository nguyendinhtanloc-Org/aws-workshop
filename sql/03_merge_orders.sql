-- ============================================================================
-- Step 2: Pre-deduplication & Upsert into silver.orders (Current State)
-- Enforces Hierarchical State Machine with Partition Pruning
-- ============================================================================

MERGE INTO iceberg.ghn_analytics.orders AS target
USING (
    SELECT 
        order_code,
        client_order_code,
        shop_id,
        status,
        is_terminal,
        delivery_attempt,
        phase_rank,
        created_at,
        COALESCE(created_date, CAST(created_at AS DATE)) AS created_date,
        updated_at,
        delivered_at,
        weight,
        shipping_fee,
        cod_amount,
        lead_time_hours,
        to_name,
        to_phone,
        to_address,
        from_province_id,
        to_province_id,
        to_district_id,
        service_type_id,
        payment_type_id,
        raw_uri
    FROM (
        SELECT enriched.*,
            ROW_NUMBER() OVER (
                PARTITION BY order_code, created_date
                ORDER BY 
                    is_terminal DESC, 
                    CASE WHEN is_terminal THEN ingest_time END ASC NULLS LAST,
                    delivery_attempt DESC, 
                    phase_rank DESC, 
                    updated_at DESC
            ) AS rn
        FROM (
            SELECT n.*,
                (status IN (
                    'delivered', 'returned', 'cancel', 'cancelled',
                    'exception', 'lost', 'damage', 'scrap'
                )) AS is_terminal
            FROM iceberg.bronze_staging.normalized_orders n
            /* created_date_filter */
        ) enriched
    )
    WHERE rn = 1
) AS source
ON target.created_date = source.created_date 
   AND target.order_code = source.order_code
WHEN MATCHED AND (
    COALESCE(target.is_redacted, false) = false AND target.is_terminal = false AND (
        source.is_terminal = true OR
        source.delivery_attempt > target.delivery_attempt OR
        (source.delivery_attempt = target.delivery_attempt AND (
            source.phase_rank > target.phase_rank OR
            (source.phase_rank = target.phase_rank AND source.updated_at > target.updated_at)
        ))
    )
) THEN
    UPDATE SET 
        shop_id = COALESCE(source.shop_id, target.shop_id),
        status = source.status,
        is_terminal = source.is_terminal,
        delivery_attempt = source.delivery_attempt,
        phase_rank = source.phase_rank,
        updated_at = source.updated_at,
        delivered_at = COALESCE(source.delivered_at, target.delivered_at),
        weight = COALESCE(source.weight, target.weight),
        shipping_fee = COALESCE(source.shipping_fee, target.shipping_fee),
        cod_amount = COALESCE(source.cod_amount, target.cod_amount),
        lead_time_hours = COALESCE(source.lead_time_hours, target.lead_time_hours),
        to_name = CASE WHEN target.is_redacted THEN target.to_name ELSE COALESCE(source.to_name, target.to_name) END,
        to_phone = CASE WHEN target.is_redacted THEN target.to_phone ELSE COALESCE(source.to_phone, target.to_phone) END,
        to_address = CASE WHEN target.is_redacted THEN target.to_address ELSE COALESCE(source.to_address, target.to_address) END,
        from_province_id = COALESCE(source.from_province_id, target.from_province_id),
        to_province_id = COALESCE(source.to_province_id, target.to_province_id),
        to_district_id = COALESCE(source.to_district_id, target.to_district_id),
        service_type_id = COALESCE(source.service_type_id, target.service_type_id),
        payment_type_id = COALESCE(source.payment_type_id, target.payment_type_id),
        ingested_at = current_timestamp,
        raw_uri = COALESCE(source.raw_uri, target.raw_uri)
WHEN NOT MATCHED THEN
    INSERT (
        order_code, client_order_code, shop_id, status, is_terminal, 
        delivery_attempt, phase_rank, created_at, created_date, 
        updated_at, delivered_at, weight, shipping_fee, 
        cod_amount, lead_time_hours, to_name, to_phone, 
        to_address, from_province_id, to_province_id, to_district_id,
        service_type_id, payment_type_id, is_redacted, redacted_at, ingested_at, raw_uri
    )
    VALUES (
        source.order_code, source.client_order_code, source.shop_id, source.status, source.is_terminal, 
        source.delivery_attempt, source.phase_rank, source.created_at, source.created_date, 
        source.updated_at, source.delivered_at, source.weight, source.shipping_fee, 
        source.cod_amount, source.lead_time_hours, source.to_name, source.to_phone, 
        source.to_address, source.from_province_id, source.to_province_id, source.to_district_id,
        source.service_type_id, source.payment_type_id, false, NULL, current_timestamp, source.raw_uri
    );

