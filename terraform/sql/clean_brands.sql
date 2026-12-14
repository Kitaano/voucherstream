SELECT * EXCEPT (rn)
FROM (
  SELECT
    CAST(JSON_VALUE(after_json, '$.brand_id') AS INT64) AS brand_id,
    JSON_VALUE(after_json, '$.name')                    AS brand,
    JSON_VALUE(after_json, '$.category')                AS category,
    ROW_NUMBER() OVER (
      PARTITION BY JSON_VALUE(after_json, '$.brand_id')
      ORDER BY kafka_offset DESC
    ) AS rn
  FROM `${project}.voucher_raw.cdc_events`
  WHERE table_name = 'brands' AND op IN ('r', 'c', 'u')
)
WHERE rn = 1
