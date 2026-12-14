SELECT
  TIMESTAMP_TRUNC(created_at, HOUR) AS payment_hour,
  method,
  COUNT(*)                     AS attempts,
  COUNTIF(status = 'SUCCESS')  AS successes,
  COUNTIF(status = 'FAILED')   AS failures,
  SAFE_DIVIDE(COUNTIF(status = 'SUCCESS'), COUNT(*)) AS success_rate
FROM `${project}.voucher_clean.payments`
GROUP BY payment_hour, method
