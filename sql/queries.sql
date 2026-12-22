-- name: one_month_by_state
SELECT c.state, count(*) items, avg(f.is_late::int) late_rate FROM {fact} f JOIN dw.dim_customer c USING(customer_key) WHERE f.purchase_date >= '2018-03-01' AND f.purchase_date < '2018-04-01' GROUP BY c.state ORDER BY late_rate DESC NULLS LAST;
-- name: one_seller_history
SELECT f.order_id, f.purchase_date, f.delay_days FROM {fact} f WHERE f.seller_key = (SELECT seller_key FROM dw.dim_seller WHERE seller_id = '48436dade18ac8b2bce089ec2a041202') ORDER BY f.purchase_date;
-- name: late_rate_rollup
SELECT c.region, d.year_month, avg(f.is_late::int) late_rate, count(*) items FROM {fact} f JOIN dw.dim_customer c USING(customer_key) JOIN dw.dim_date d USING(date_key) GROUP BY ROLLUP(c.region, d.year_month);
