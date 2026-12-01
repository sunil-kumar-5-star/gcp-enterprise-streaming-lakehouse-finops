-- ============================================================================
-- BigQuery FinOps & Slot Contention Audit (INFORMATION_SCHEMA.JOBS_BY_PROJECT)
-- Identifies expensive queries, uncached BI repeats, and per-user TB billed.
-- ============================================================================

SELECT
    user_email,
    job_id,
    DATE(creation_time) AS run_date,
    ROUND(total_bytes_billed / POW(1024, 4), 4) AS tb_billed,
    ROUND((total_bytes_billed / POW(1024, 4)) * 6.25, 2) AS est_ondemand_cost_usd,
    ROUND(total_slot_ms / NULLIF(TIMESTAMP_DIFF(end_time, start_time, MILLISECOND), 0), 1) AS avg_slots_used,
    cache_hit,
    LEFT(REGEXP_REPLACE(query, r'\s+', ' '), 160) AS query_snippet
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
  AND error_result IS NULL
  AND total_bytes_billed > 10 * POW(1024, 3) -- >10 GB billed
ORDER BY total_bytes_billed DESC
LIMIT 50;
