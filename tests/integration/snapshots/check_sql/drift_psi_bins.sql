-- query
WITH

        days AS (
            SELECT
                CAST(d AS DATE) = DATE '2024-01-10' AS is_current,
                amount AS value
            FROM
                "koality_stage"."koality_23c44ce3"."ShopOrders"
            WHERE
                CAST(d AS DATE) BETWEEN DATE '2024-01-10' - INTERVAL 3 DAY AND DATE '2024-01-10'
                AND amount IS NOT NULL

        ),
        counts AS (
            SELECT
                NULLIF(COUNT(*) FILTER (WHERE is_current), 0) AS current_rows,
                NULLIF(COUNT(*) FILTER (WHERE NOT is_current), 0) AS reference_rows
            FROM
                days
        ),
        edges AS (
            SELECT DISTINCT
                UNNEST(QUANTILE_CONT(value, [0.5])) AS edge,
                UNNEST(QUANTILE_CONT(TRY_CAST(value AS DOUBLE), [0.5])) AS number_edge
            FROM
                days
            WHERE
                NOT is_current
        ),
        binned AS (
            SELECT
                is_current,
                (
                    SELECT COUNT(*) FROM edges WHERE COALESCE(number_edge < TRY_CAST(value AS DOUBLE), edge < value)
                ) AS value
            FROM
                days
        ),
        shares AS (
            SELECT
                value,
                IF(ANY_VALUE(current_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE is_current) / ANY_VALUE(current_rows), 0.0001)) AS actual,
                IF(ANY_VALUE(reference_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE NOT is_current) / ANY_VALUE(reference_rows), 0.0001)) AS expected
            FROM
                binned, counts
            GROUP BY
                value
        )
            SELECT
                SUM((actual - expected) * LN(actual / expected)) AS amount_psi_2_bins
            FROM
                shares

-- data exists query
SELECT
            IF(COUNT(amount) > 0, '', 'ShopOrders') AS empty_table
        FROM
            "koality_stage"."koality_23c44ce3"."ShopOrders"
        WHERE
            CAST(d AS DATE) = DATE '2024-01-10'
