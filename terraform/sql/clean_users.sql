-- Name and email are left out on purpose: analytics doesn't need PII.
SELECT * EXCEPT (rn)
FROM (
  SELECT
    CAST(JSON_VALUE(after_json, '$.user_id') AS INT64) AS user_id,
    JSON_VALUE(after_json, '$.city')                   AS city,
    TIMESTAMP(JSON_VALUE(after_json, '$.created_at'))  AS created_at,
    ROW_NUMBER() OVER (
      PARTITION BY JSON_VALUE(after_json, '$.user_id')
      ORDER BY kafka_offset DESC
    ) AS rn
  FROM `${project}.voucher_raw.cdc_events`
  WHERE table_name = 'users' AND op IN ('r', 'c', 'u')
)
WHERE rn = 1
