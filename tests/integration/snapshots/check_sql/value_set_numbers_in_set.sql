-- query
SELECT
            AVG(IF(CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) IN ('10', '40') ELSE amount IN (10, 40) END, 1, 0)) AS amount_values_in_set_ratio
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- source aggregate (duckdb)
AVG(CASE WHEN CASE WHEN regexp_matches(typeof(amount), '^\w*VARCHAR(\((\d+|MAX)\))?$') OR starts_with(typeof(amount), 'ENUM(') THEN CAST(amount AS VARCHAR) IN ('10', '40') ELSE amount IN (10, 40) END THEN 1e0 ELSE 0e0 END)
