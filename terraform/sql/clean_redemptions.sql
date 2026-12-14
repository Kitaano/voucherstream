SELECT * EXCEPT (rn)
FROM (
  SELECT
    CAST(JSON_VALUE(after_json, '$.redemption_id') AS INT64) AS redemption_id,
    CAST(JSON_VALUE(after_json, '$.order_id') AS INT64)      AS order_id,
    CAST(JSON_VALUE(after_json, '$.amount') AS NUMERIC)      AS amount,
    TIMESTAMP(JSON_VALUE(after_json, '$.redeemed_at'))       AS redeemed_at,
    ROW_NUMBER() OVER (
      PARTITION BY JSON_VALUE(after_json, '$.redemption_id')
      ORDER BY kafka_offset DESC
    ) AS rn
  FROM `${project}.voucher_raw.cdc_events`
  WHERE table_name = 'redemptions' AND op IN ('r', 'c', 'u')
)
WHERE rn = 1
