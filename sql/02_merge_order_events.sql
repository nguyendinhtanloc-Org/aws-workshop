-- ============================================================================
-- Step 1: Idempotent Merge into silver.order_events
-- Pre-deduplicates source records by event_id and appends if not exists
-- ============================================================================

MERGE INTO iceberg.ghn_analytics.order_events AS target
USING (
    SELECT order_code, status, updated_at, created_date,
           max(delivery_attempt) AS delivery_attempt,
           max(phase_rank) AS phase_rank,
           COALESCE(min(event_id),
               to_hex(sha256(to_utf8(concat(order_code, '||', status, '||', to_iso8601(updated_at)))))
           ) AS event_id,
           min(raw_uri) AS raw_uri
    FROM iceberg.bronze_staging.normalized_orders
    /* created_date_filter */
    GROUP BY order_code, status, updated_at, created_date
) AS source
ON target.created_date = source.created_date 
   AND target.order_code = source.order_code
   AND target.status = source.status
   AND target.updated_at = source.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        order_code, 
        status, 
        updated_at, 
        created_date, 
        event_id, 
        delivery_attempt,
        phase_rank,
        ingested_at,
        raw_uri
    )
    VALUES (
        source.order_code, 
        source.status, 
        source.updated_at, 
        source.created_date, 
        source.event_id, 
        source.delivery_attempt,
        source.phase_rank,
        current_timestamp,
        source.raw_uri
    );

