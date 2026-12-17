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
        quantiles AS (
            SELECT
                QUANTILE_CONT(value, [0.5]) AS edges,
                COUNT(*) - 1 AS last
            FROM
                days
            WHERE
                NOT is_current
        ),
        positions AS (
            SELECT
                edges[i] AS edge,
                last * i // 2 AS position,
                last * i % 2 AS remainder
            FROM
                quantiles, range(1, 2) AS bins(i)
        ),
        ranked AS (
            SELECT
                value,
                TRY_CAST(value AS DOUBLE) AS number,
                ROW_NUMBER() OVER (ORDER BY value ASC) - 1 AS position
            FROM
                days
            WHERE
                NOT is_current
        ),
        edges AS (
            SELECT DISTINCT
                -- Also between two equal values: QUANTILE_CONT's of a TIMESTAMP_NS has no nanoseconds
                IF(remainder = 0 OR below.value = above.value, below.value, positions.edge) AS edge,
                CASE
                    WHEN remainder = 0 THEN below.number
                    WHEN isfinite(below.number) AND isfinite(above.number)
                        THEN below.number + (above.number - below.number) * remainder / 2
                    -- QUANTILE_CONT's next to an infinity (its, not the NaN of inf - inf)
                    ELSE TRY_CAST(positions.edge AS DOUBLE)
                END AS number_edge
            FROM
                positions
            LEFT JOIN
                ranked AS below
            ON
                below.position = positions.position
            LEFT JOIN
                ranked AS above
            ON
                remainder > 0 AND above.position = positions.position + 1
        ),
        lowest_bin AS (
            SELECT
                value,
                number,
                COUNT(*) AS value_rows,
                MIN(position) AS position
            FROM
                ranked,
                (SELECT edge, number_edge FROM edges ORDER BY number_edge ASC, edge ASC LIMIT 1) AS lowest_edge
            WHERE
                NOT COALESCE(number_edge < number, edge < value)
            GROUP BY
                value, number
        ),
        -- The smallest value, if the lowest bin's largest one alone has a bin's share, not as one of a few rows
        lowest AS (
            SELECT
                ARG_MIN(value, position) AS value,
                ARG_MIN(number, position) AS number
            FROM
                lowest_bin
            HAVING
                ARG_MAX(value_rows, position) * 2 >= (SELECT COUNT(*) FROM ranked)
                AND (ARG_MAX(value_rows, position) > 1 OR (SELECT COUNT(*) FROM ranked) = 1)
        ),
        binned AS (
            SELECT
                is_current,
                (
                    SELECT COUNT(*) FROM edges WHERE COALESCE(number_edge < TRY_CAST(value AS DOUBLE), edge < value)
                ) - (
                    SELECT COUNT(*) FROM lowest
                    WHERE COALESCE(TRY_CAST(days.value AS DOUBLE) < lowest.number, days.value < lowest.value)
                ) AS value
            FROM
                days
        ),
        shares AS (
            SELECT
                value,
                IF(ANY_VALUE(current_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE is_current) * 1e0 / ANY_VALUE(current_rows), 0.0001)) AS actual,
                IF(ANY_VALUE(reference_rows) IS NULL, NULL, GREATEST(COUNT(*) FILTER (WHERE NOT is_current) * 1e0 / ANY_VALUE(reference_rows), 0.0001)) AS expected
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
