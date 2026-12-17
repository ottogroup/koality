-- query
SELECT
            (CAST(epoch_us(TIMESTAMP '2024-01-11 00:00:00') AS HUGEINT) - epoch_us(latest)) * 1e0 / 3600000000 AS ordered_at_as_timestamp_freshness_hours
        FROM
            (
        SELECT
            MAX(TRY_CAST(ordered_at AS TIMESTAMP)) AS latest,
            COUNT(ordered_at) AS koality_values
        FROM
            "raw_orders"
        WHERE
    (CASE WHEN typeof(TRY_CAST(ordered_at AS TIMESTAMP)) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN typeof(TRY_CAST(ordered_at AS TIMESTAMP)) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN regexp_matches(typeof(TRY_CAST(ordered_at AS TIMESTAMP)), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00', CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS DATE) <= DATE '2024-01-10') ELSE CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS DATE) <= DATE '2024-01-10' END OR TRY_CAST(ordered_at AS TIMESTAMP) IS NULL)
    AND CASE WHEN typeof(d) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(d AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN typeof(d) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(d AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN regexp_matches(typeof(d), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(d AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(d AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00', CAST(d AS DATE) <= DATE '2024-01-10') ELSE CAST(d AS DATE) <= DATE '2024-01-10' END
        ) AS latest_value

-- data exists query
SELECT
            IF(COALESCE(MAX(koality_values), 0) = 0, 'raw_orders', '') AS empty_table
        FROM
            (
        SELECT
            MAX(TRY_CAST(ordered_at AS TIMESTAMP)) AS latest,
            COUNT(ordered_at) AS koality_values
        FROM
            "raw_orders"
        WHERE
    (CASE WHEN typeof(TRY_CAST(ordered_at AS TIMESTAMP)) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN typeof(TRY_CAST(ordered_at AS TIMESTAMP)) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN regexp_matches(typeof(TRY_CAST(ordered_at AS TIMESTAMP)), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00', CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS DATE) <= DATE '2024-01-10') ELSE CAST(TRY_CAST(ordered_at AS TIMESTAMP) AS DATE) <= DATE '2024-01-10' END OR TRY_CAST(ordered_at AS TIMESTAMP) IS NULL)
    AND CASE WHEN typeof(d) = 'TIMESTAMP WITH TIME ZONE' THEN TRY_CAST(d AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN typeof(d) = 'TIMESTAMPTZ_NS' THEN TRY_CAST(d AS TIMESTAMPTZ_NS) < TIMESTAMPTZ '2024-01-11 00:00:00+00' WHEN regexp_matches(typeof(d), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(d AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN COALESCE(TRY_CAST(regexp_replace(upper(trim(CAST(d AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ) < TIMESTAMPTZ '2024-01-11 00:00:00+00', CAST(d AS DATE) <= DATE '2024-01-10') ELSE CAST(d AS DATE) <= DATE '2024-01-10' END
        ) AS latest_value
