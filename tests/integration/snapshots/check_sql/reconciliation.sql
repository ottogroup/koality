-- query
WITH
            lefty AS (
                SELECT (
                    SELECT
                        CAST((
SUM(amount)
                        ) AS DOUBLE)
                    FROM
                        "koality_stage"."koality_23c44ce3"."ShopOrders"
                    WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
                ) AS koality_value
            ),
            righty AS (
                SELECT (
                    SELECT
                        CAST((
SUM(amount)
                        ) AS DOUBLE)
                    FROM
                        "koality_stage"."koality_23c44ce3"."ShopOrders"
                    WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('A', 'B')
                ) AS koality_value
            )
        SELECT
            CASE
                    WHEN lefty.koality_value = 0 THEN IF(righty.koality_value = 0, 0.0, NULL)
                    ELSE (righty.koality_value - lefty.koality_value) / ABS(lefty.koality_value)
                END AS amount_difference
        FROM
            lefty, righty

-- data exists query
WITH
        righty AS (
            SELECT
                COUNT(*) AS right_counter,
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('A', 'B')
        ),

        lefty AS (
            SELECT
                COUNT(*) AS left_counter,
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
        )

        SELECT
            IF(
                (SELECT * FROM lefty) > 0,
                IF((SELECT * FROM righty) > 0, '', 'ShopOrders'),
                'ShopOrders'
            ) AS empty_table,
            IF((SELECT * FROM lefty) > 0, 'right', IF((SELECT * FROM righty) > 0, 'left', 'both')) AS empty_side
