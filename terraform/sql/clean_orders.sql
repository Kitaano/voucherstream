-- Latest state of each order. The highest Kafka offset per key is the newest change.
SELECT * EXCEPT (rn)
FROM (
  SELECT
    CAST(JSON_VALUE(after_json, '$.order_id') AS INT64)  AS order_id,
    CAST(JSON_VALUE(after_json, '$.user_id') AS INT64)   AS user_id,
    CAST(JSON_VALUE(after_json, '$.brand_id') AS INT64)  AS brand_id,
    CAST(JSON_VALUE(after_json, '$.amount') AS NUMERIC)  AS amount,
    JSON_VALUE(after_json, '$.status')                   AS status,
    TIMESTAMP(JSON_VALUE(after_json, '$.created_at'))    AS created_at,
    TIMESTAMP(JSON_VALUE(after_json, '$.updated_at'))    AS updated_at,
    ROW_NUMBER() OVER (
      PARTITION BY JSON_VALUE(after_json, '$.order_id')
      ORDER BY kafka_offset DESC
    ) AS rn
  FROM `${project}.voucher_raw.cdc_events`
  WHERE table_name = 'orders' AND op IN ('r', 'c', 'u')
)
WHERE rn = 1
