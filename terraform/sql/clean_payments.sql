SELECT * EXCEPT (rn)
FROM (
  SELECT
    CAST(JSON_VALUE(after_json, '$.payment_id') AS INT64) AS payment_id,
    CAST(JSON_VALUE(after_json, '$.order_id') AS INT64)   AS order_id,
    CAST(JSON_VALUE(after_json, '$.user_id') AS INT64)    AS user_id,
    CAST(JSON_VALUE(after_json, '$.amount') AS NUMERIC)   AS amount,
    JSON_VALUE(after_json, '$.method')                    AS method,
    JSON_VALUE(after_json, '$.status')                    AS status,
    JSON_VALUE(after_json, '$.failure_reason')            AS failure_reason,
    TIMESTAMP(JSON_VALUE(after_json, '$.created_at'))     AS created_at,
    ROW_NUMBER() OVER (
      PARTITION BY JSON_VALUE(after_json, '$.payment_id')
      ORDER BY kafka_offset DESC
    ) AS rn
  FROM `${project}.voucher_raw.cdc_events`
  WHERE table_name = 'payments' AND op IN ('r', 'c', 'u')
)
WHERE rn = 1
