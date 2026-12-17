-- query
SELECT
            QUANTILE_CONT((
CAST(CASE
    WHEN typeof(loaded_at) IN ('TIMESTAMP WITH TIME ZONE', 'TIMESTAMPTZ_NS') THEN epoch_us(CAST(loaded_at AS TIMESTAMPTZ))
    WHEN regexp_matches(typeof(loaded_at), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(loaded_at AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN epoch_us(CAST(regexp_replace(upper(trim(CAST(loaded_at AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ))
    ELSE epoch_us(CAST(loaded_at AS TIMESTAMP))
END AS HUGEINT)
-
CASE
    WHEN typeof(event_time) IN ('TIMESTAMP WITH TIME ZONE', 'TIMESTAMPTZ_NS') THEN epoch_us(CAST(event_time AS TIMESTAMPTZ))
    WHEN regexp_matches(typeof(event_time), '^\w*VARCHAR(\((\d+|MAX)\))?$') AND regexp_matches(upper(trim(CAST(event_time AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*[^0-9:.\s]\S*$') THEN epoch_us(CAST(regexp_replace(upper(trim(CAST(event_time AS VARCHAR))), '\s+([+-][0-9]|Z$)', '\1') AS TIMESTAMPTZ))
    ELSE epoch_us(CAST(event_time AS TIMESTAMP))
END
), 0.5) / 60000000 AS event_time_loaded_at_lag_quantile_0_5_minutes
        FROM
            "koality_stage".main."loads"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'

-- data exists query
SELECT
            IF(COUNT(*) > 0, '', 'loads') AS empty_table
        FROM
            "koality_stage".main."loads"

WHERE
    CAST(d AS DATE) = DATE '2024-01-10'
