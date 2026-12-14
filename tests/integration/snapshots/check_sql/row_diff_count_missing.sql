-- query
WITH
            lefty AS (
                SELECT
                    shop AS koality_key_0,
                    amount AS koality_value_0,
                    status AS koality_value_1,
                    TRUE AS koality_in_left,
                    ROW_NUMBER() OVER () AS koality_row
                FROM
                    "koality_stage"."koality_23c44ce3"."ShopOrders"
                WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
            ),
            righty AS (
                SELECT
                    shop AS koality_key_0,
                    amount AS koality_value_0,
                    status AS koality_value_1,
                    TRUE AS koality_in_right,
                    ROW_NUMBER() OVER () AS koality_row
                FROM
                    "koality_stage"."koality_23c44ce3"."ShopOrders"
                WHERE
    CAST(d AS DATE) = DATE '2024-01-09'
            ),
            pairs AS (
                SELECT
                    COALESCE(lefty.koality_key_0, righty.koality_key_0) AS koality_key_0,
                    IF(COALESCE(lefty.koality_key_0, righty.koality_key_0) IS NULL, COALESCE(lefty.koality_row, -righty.koality_row), NULL) AS koality_null_key,
                    lefty.koality_in_left IS NOT NULL AS koality_in_left,
                    righty.koality_in_right IS NOT NULL AS koality_in_right,
                    lefty.koality_in_left IS NOT NULL AND righty.koality_in_right IS NOT NULL AS koality_matched,
                    koality_matched AND lefty.koality_value_0 IS DISTINCT FROM righty.koality_value_0 AS koality_differs_0,
                    koality_matched AND lefty.koality_value_1 IS DISTINCT FROM righty.koality_value_1 AS koality_differs_1
                FROM
                    lefty
                FULL OUTER JOIN
                    righty
                ON
                    lefty.koality_key_0 = righty.koality_key_0
            ),
            keys AS (
                SELECT
                    koality_key_0,
                    koality_null_key,
                    BOOL_OR(koality_in_left) AS koality_in_left,
                    BOOL_OR(koality_in_right) AS koality_in_right,
                    BOOL_OR(koality_matched) AS koality_in_both,
                    BOOL_OR(koality_differs_0) AS koality_differs_0,
                    BOOL_OR(koality_differs_1) AS koality_differs_1
                FROM
                    pairs
                GROUP BY
                    koality_key_0, koality_null_key
            )
        SELECT
            COUNTIF(NOT koality_in_both OR koality_differs_0 OR koality_differs_1) * 1e0 / NULLIF(COUNT(*), 0) AS row_diff_ratio
        FROM
            keys

-- data exists query
WITH
        righty AS (
            SELECT
                COUNT(*) AS right_counter,
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
    CAST(d AS DATE) = DATE '2024-01-09'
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
