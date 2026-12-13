-- query
WITH
            lefty AS (
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact
                FROM (
                    SELECT (
                        SELECT
                            (
SUM(amount)
                            )
                        FROM
                            "koality_stage"."koality_23c44ce3"."ShopOrders"
                        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
                    ) AS koality_value
                )
            ),
            righty AS (
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact
                FROM (
                    SELECT (
                        SELECT
                            (
SUM(amount)
                            )
                        FROM
                            "koality_stage"."koality_23c44ce3"."ShopOrders"
                        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('A', 'B')
                    ) AS koality_value
                )
            )
        SELECT
            CASE
                    WHEN lefty.koality_value = 0 THEN IF(righty.koality_value = 0, 0.0, NULL)
                    WHEN (lefty.koality_inexact OR righty.koality_inexact)
                        AND isfinite(lefty.koality_value) AND isfinite(righty.koality_value)
                        AND ABS(righty.koality_value - lefty.koality_value)
                        <= 1e-12 * GREATEST(ABS(lefty.koality_value), ABS(righty.koality_value))
                        THEN 0.0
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
