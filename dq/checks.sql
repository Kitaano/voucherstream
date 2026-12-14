-- Data quality checks. Each ASSERT stops the script with its message if it fails.
-- Run: bq query --use_legacy_sql=false "$(cat dq/checks.sql)"

ASSERT (SELECT COUNT(*) FROM `voucher_clean.orders` WHERE order_id IS NULL OR amount IS NULL) = 0
  AS 'orders: null order_id or amount';

ASSERT (SELECT COUNT(*) FROM `voucher_clean.orders` WHERE amount <= 0) = 0
  AS 'orders: non-positive amount';

ASSERT (SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM `voucher_clean.orders`) = 0
  AS 'orders: duplicate order_id after dedup';

ASSERT (
  SELECT COUNT(*)
  FROM `voucher_clean.redemptions` AS r
  JOIN `voucher_clean.orders` AS o USING (order_id)
  WHERE r.amount > o.amount
) = 0
  AS 'redemptions: redeemed more than the card value';

ASSERT (SELECT COUNT(*) FROM `voucher_clean.payments` WHERE status NOT IN ('SUCCESS', 'FAILED')) = 0
  AS 'payments: unknown status';

ASSERT (
  SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingested_at), MINUTE)
  FROM `voucher_raw.cdc_events`
  WHERE ingested_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
) <= 15
  AS 'freshness: no new events in the last 15 minutes';
