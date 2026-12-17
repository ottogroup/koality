-- Data that hardly varies from 2024-01-01 to 2024-02-29 (and the 3 days before, which some checks compare with):
-- 3,000 or 3,001 orders a day, of which a few miss a value, a customer or a quantity. But 2024-02-08 is a bad day.
CREATE TABLE orders AS
SELECT
    day::DATE AS day,
    n AS order_id,
    CASE WHEN n >= d * 3 % 2 THEN 'a@b.c' END AS email,
    CASE WHEN n >= CASE WHEN bad THEN 6 ELSE 1 END THEN '555' END AS phone,
    CASE WHEN n >= 320 + d * 5 % 3 + CASE WHEN bad THEN 12 ELSE 0 END THEN n % 100 ELSE 1000 + n END AS customer_id,
    CASE WHEN n < d * 3 % 5 THEN 0 WHEN bad AND n % 10 = 0 THEN 1 ELSE n % 9 END AS qty,
    day + INTERVAL 23 HOUR + INTERVAL 59 MINUTE - CASE WHEN bad THEN INTERVAL 1 HOUR ELSE INTERVAL (d % 2) SECOND END
        - n * INTERVAL 1 MILLISECOND AS updated_at
FROM (
    SELECT day, day = DATE '2024-02-08' AS bad, date_diff('day', DATE '2023-12-29', day) AS d
    FROM generate_series(DATE '2023-12-29', DATE '2024-02-29', INTERVAL 1 DAY) days(day)
), range(3001) numbers(n)
WHERE n < 3000 + d % 2 - CASE WHEN bad THEN 100 ELSE 0 END;
CREATE TABLE customers AS SELECT DISTINCT day, customer_id FROM orders WHERE customer_id < 100;
