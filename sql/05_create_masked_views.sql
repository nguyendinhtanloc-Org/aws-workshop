-- ============================================================================
-- Step 4: Security & Privacy Views (Law on Personal Data Protection 91/2025/QH15)
-- Masks sensitive PII for Business Intelligence and data analysts while
-- preserving 'REDACTED' markers and NULL/empty values accurately.
-- ============================================================================

CREATE OR REPLACE VIEW ghn_analytics.orders_masked AS
SELECT
    order_code,
    client_order_code,
    shop_id,
    status,
    is_terminal,
    delivery_attempt,
    phase_rank,
    created_at,
    created_date,
    updated_at,
    delivered_at,
    weight,
    shipping_fee,
    cod_amount,
    lead_time_hours,
    CASE
        WHEN to_name IS NULL OR TRIM(to_name) = '' THEN NULL
        WHEN to_name = 'REDACTED' THEN 'REDACTED'
        ELSE CONCAT(SUBSTR(TRIM(to_name), 1, 1), '***')
    END AS to_name_masked,
    CASE
        WHEN to_phone IS NULL OR TRIM(to_phone) = '' THEN NULL
        WHEN to_phone = 'REDACTED' THEN 'REDACTED'
        WHEN LENGTH(TRIM(to_phone)) <= 5 THEN '*****'
        ELSE CONCAT(
            SUBSTR(TRIM(to_phone), 1, 3),
            '*****',
            SUBSTR(TRIM(to_phone), LENGTH(TRIM(to_phone)) - 1, 2)
        )
    END AS to_phone_masked,
    from_province_id,
    to_province_id,
    to_district_id,
    service_type_id,
    payment_type_id,
    ingested_at
FROM ghn_analytics.orders;
