-- Rule: a user's very first order is worth 5,000 or more
SELECT order_id, user_id, amount, status, created_at
FROM (
  SELECT
    o.*,
    ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY created_at, order_id) AS nth_order
  FROM `${project}.voucher_clean.orders` AS o
)
WHERE nth_order = 1 AND amount >= 5000
