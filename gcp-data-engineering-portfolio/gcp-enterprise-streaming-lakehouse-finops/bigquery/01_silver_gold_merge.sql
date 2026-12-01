-- ============================================================================
-- BigQuery Lakehouse: Bronze -> Silver Idempotent MERGE, Gold Mat View & RLS
-- ============================================================================

-- 1. Bronze Table (Partitioned by ingestion_ts, Clustered by region)
CREATE TABLE IF NOT EXISTS `lakehouse_bronze_prod.orders_events_raw` (
    event_id            STRING NOT NULL,
    event_ts            TIMESTAMP NOT NULL,
    region              STRING NOT NULL,
    customer_email_hash STRING NOT NULL,
    amount_usd          NUMERIC NOT NULL,
    ingestion_ts        TIMESTAMP NOT NULL
)
PARTITION BY DATE(ingestion_ts)
CLUSTER BY region
OPTIONS (
    partition_expiration_days = 90,
    require_partition_filter = TRUE
);

-- 2. Silver Table (Deduplicated, Partitioned by event_ts, Clustered by region, customer_email_hash)
CREATE TABLE IF NOT EXISTS `lakehouse_silver_prod.orders_events_clean` (
    event_id            STRING NOT NULL,
    event_date          DATE NOT NULL,
    event_ts            TIMESTAMP NOT NULL,
    region              STRING NOT NULL,
    customer_email_hash STRING NOT NULL,
    amount_usd          NUMERIC NOT NULL,
    updated_at          TIMESTAMP NOT NULL
)
PARTITION BY event_date
CLUSTER BY region, customer_email_hash
OPTIONS (
    require_partition_filter = TRUE
);

-- 3. Idempotent Incremental MERGE (Handles Pub/Sub at-least-once duplicates & late arrivals)
MERGE `lakehouse_silver_prod.orders_events_clean` AS target
USING (
    SELECT
        event_id,
        DATE(event_ts) AS event_date,
        event_ts,
        region,
        customer_email_hash,
        amount_usd,
        CURRENT_TIMESTAMP() AS updated_at
    FROM `lakehouse_bronze_prod.orders_events_raw`
    WHERE DATE(ingestion_ts) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC, ingestion_ts DESC) = 1
) AS src
ON target.event_id = src.event_id
   AND target.event_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
WHEN MATCHED AND src.event_ts > target.event_ts THEN
    UPDATE SET
        target.amount_usd = src.amount_usd,
        target.region     = src.region,
        target.updated_at = src.updated_at
WHEN NOT MATCHED THEN
    INSERT (event_id, event_date, event_ts, region, customer_email_hash, amount_usd, updated_at)
    VALUES (src.event_id, src.event_date, src.event_ts, src.region, src.customer_email_hash, src.amount_usd, src.updated_at);

-- 4. Gold Materialized View (Zero-maintenance incremental aggregation for BI)
CREATE MATERIALIZED VIEW IF NOT EXISTS `lakehouse_gold_prod.mv_daily_regional_revenue`
PARTITION BY event_date
CLUSTER BY region
OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 30) AS
SELECT
    event_date,
    region,
    COUNT(1)        AS order_count,
    SUM(amount_usd) AS total_revenue_usd
FROM `lakehouse_silver_prod.orders_events_clean`
GROUP BY event_date, region;

-- 5. BigQuery Row-Level Access Policy (Eliminates regional table duplication)
CREATE OR REPLACE ROW ACCESS POLICY rls_emea_analysts
ON `lakehouse_silver_prod.orders_events_clean`
GRANT TO ("group:emea-bi-analysts@company.com")
FILTER USING (region = 'EMEA');

CREATE OR REPLACE ROW ACCESS POLICY rls_global_admins
ON `lakehouse_silver_prod.orders_events_clean`
GRANT TO ("group:data-platform-admins@company.com")
FILTER USING (TRUE);
