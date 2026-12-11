-- query
WITH
            righty AS (
                SELECT DISTINCT
                    shop AS koality_join_0,
                    TRUE AS in_right_table
                FROM
                    "koality_stage".main."shops"

            ),
            lefty AS (
                SELECT
                    *
                FROM
                    "koality_stage"."koality_23c44ce3"."ShopOrders"
                WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
            )

            SELECT
                CASE
                    WHEN COUNT(*) = 0 THEN 0.0
                    ELSE ROUND(COUNTIF(righty.in_right_table IS TRUE) / COUNT(*), 3)
                END AS shop_matchrate
            FROM
                lefty
            LEFT JOIN
                righty
            ON
                lefty.shop = righty.koality_join_0

-- data exists query
WITH
        righty AS (
            SELECT
                COUNT(*) AS right_counter,
            FROM
                "koality_stage".main."shops"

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
                IF((SELECT * FROM righty) > 0, '', 'shops'),
                'ShopOrders'
            ) AS empty_table
