-- GMV counts cards that were paid for and not refunded
SELECT
  TIMESTAMP_TRUNC(o.created_at, HOUR) AS order_hour,
  b.brand,
  b.category,
  COUNT(*)              AS orders,
  SUM(o.amount)         AS gmv,
  ROUND(AVG(o.amount), 2) AS aov
FROM `${project}.voucher_clean.orders` AS o
JOIN `${project}.voucher_clean.brands` AS b USING (brand_id)
WHERE o.status IN ('PAID', 'ISSUED', 'REDEEMED')
GROUP BY order_hour, b.brand, b.category
