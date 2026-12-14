-- "Open" cards are issued but not yet redeemed. After expiry they become breakage.
SELECT
  b.brand,
  COUNTIF(o.status IN ('ISSUED', 'REDEEMED')) AS cards_issued,
  COUNTIF(o.status = 'REDEEMED')              AS cards_redeemed,
  SAFE_DIVIDE(COUNTIF(o.status = 'REDEEMED'),
              COUNTIF(o.status IN ('ISSUED', 'REDEEMED'))) AS redemption_rate,
  SUM(IF(o.status = 'ISSUED', o.amount, 0))   AS open_value
FROM `${project}.voucher_clean.orders` AS o
JOIN `${project}.voucher_clean.brands` AS b USING (brand_id)
GROUP BY b.brand
