SELECT
  DATE(created_at, 'Asia/Kolkata') AS payment_date,
  method,
  failure_reason,
  COUNT(*) AS failures
FROM `${project}.voucher_clean.payments`
WHERE status = 'FAILED'
GROUP BY payment_date, method, failure_reason
