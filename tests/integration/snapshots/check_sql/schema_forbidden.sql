-- query
WITH
            expected (ordinal, column_name, column_type) AS (
                VALUES
                (0, 'SHOP', 'BOOLEAN')
            ),
            mismatches AS (
                SELECT
                    expected.ordinal,
                    expected.column_name,
                    expected.column_type AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    expected
                    LEFT JOIN (DESCRIBE "ShopOrders") AS actual ON LOWER(actual.column_name) = LOWER(expected.column_name)
                WHERE
                    actual.column_type IS NULL
                    OR UPPER(REPLACE(actual.column_type, ' ', '')) <> UPPER(REPLACE(expected.column_type, ' ', ''))
                UNION ALL
                SELECT
                    1 AS ordinal,
                    actual.column_name,
                    NULL AS expected_type,
                    actual.column_type AS actual_type
                FROM
                    (DESCRIBE "ShopOrders") AS actual
                WHERE
                    NOT EXISTS (SELECT 1 FROM expected WHERE LOWER(expected.column_name) = LOWER(actual.column_name))
                    AND (LOWER(actual.column_name) LIKE LOWER('SKU%') ESCAPE '\'
                        OR LOWER(actual.column_name) LIKE LOWER('stat_s') ESCAPE '\'
                        OR LOWER(actual.column_name) LIKE LOWER('nope') ESCAPE '\')
            )

        SELECT
            COUNT(*) AS schema_mismatches
        FROM
            mismatches

-- data exists query
SELECT
            '' AS empty_table
