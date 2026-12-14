-- query
WITH
            lefty AS (
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact,
                    IF(typeof(koality_value) IN ('DOUBLE', 'FLOAT') AND isfinite(TRY_CAST(koality_scale AS DOUBLE)), LEAST(GREATEST(TRY_CAST(koality_summed AS BIGINT) - 1, 0) * 1.1102230246251565e-16, 1e-12) * TRY_CAST(koality_scale AS DOUBLE), NULL) AS koality_error
                FROM (
                    SELECT koality_side.* FROM (SELECT (
                        SELECT
                            struct_pack(
                                koality_summed := (
COUNT(NULLIF(ABS(TRY_CAST(IF(typeof((amount)) IN ('DOUBLE', 'FLOAT'), (amount), NULL) AS DOUBLE)), 0))
                                ),
                                koality_value := (
SUM(amount)
                                ),
                                koality_scale := (
SUM(ABS(TRY_CAST(IF(typeof((amount)) IN ('DOUBLE', 'FLOAT'), (amount), NULL) AS DOUBLE)))
                                )
                            )
                        FROM
                            "koality_stage"."koality_23c44ce3"."ShopOrders"
                        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
                    ) AS koality_side)
                )
            ),
            righty AS (
                SELECT
                    CAST(koality_value AS DOUBLE) AS koality_value,
                    typeof(koality_value) IN ('DOUBLE', 'FLOAT') AS koality_inexact,
                    IF(typeof(koality_value) IN ('DOUBLE', 'FLOAT') AND isfinite(TRY_CAST(koality_scale AS DOUBLE)), LEAST(GREATEST(TRY_CAST(koality_summed AS BIGINT) - 1, 0) * 1.1102230246251565e-16, 1e-12) * TRY_CAST(koality_scale AS DOUBLE), NULL) AS koality_error
                FROM (
                    SELECT koality_side.* FROM (SELECT (
                        SELECT
                            struct_pack(
                                koality_summed := (
COUNT(NULLIF(ABS(TRY_CAST(IF(typeof((amount)) IN ('DOUBLE', 'FLOAT'), (amount), NULL) AS DOUBLE)), 0))
                                ),
                                koality_value := (
SUM(amount)
                                ),
                                koality_scale := (
SUM(ABS(TRY_CAST(IF(typeof((amount)) IN ('DOUBLE', 'FLOAT'), (amount), NULL) AS DOUBLE)))
                                )
                            )
                        FROM
                            "koality_stage"."koality_23c44ce3"."ShopOrders"
                        WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
AND
    shop IN ('A', 'B')
                    ) AS koality_side)
                )
            )
        SELECT
            CASE
                    WHEN (lefty.koality_inexact OR righty.koality_inexact)
                        AND isfinite(lefty.koality_value) AND isfinite(righty.koality_value)
                        AND ABS(righty.koality_value - lefty.koality_value)
                        <= GREATEST(
                            1e-12 * GREATEST(ABS(lefty.koality_value), ABS(righty.koality_value)),
                            COALESCE(lefty.koality_error, 0) + COALESCE(righty.koality_error, 0)
                        )
                        THEN 0.0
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
