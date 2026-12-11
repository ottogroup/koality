-- query
SELECT
            ROUND(QUANTILE_CONT((
CASE
    WHEN typeof(loaded_at) = 'TIMESTAMP WITH TIME ZONE' THEN epoch(CAST(loaded_at AS TIMESTAMPTZ))
    WHEN typeof(loaded_at) = 'VARCHAR' AND regexp_matches(upper(trim(CAST(loaded_at AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?([zZ]|[+-][0-9]{2}(:?[0-9]{2}){0,2})$') THEN epoch(CAST(upper(trim(CAST(loaded_at AS VARCHAR))) AS TIMESTAMPTZ))
    ELSE epoch(CAST(loaded_at AS TIMESTAMP))
END
-
CASE
    WHEN typeof(event_time) = 'TIMESTAMP WITH TIME ZONE' THEN epoch(CAST(event_time AS TIMESTAMPTZ))
    WHEN typeof(event_time) = 'VARCHAR' AND regexp_matches(upper(trim(CAST(event_time AS VARCHAR))), '[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?([zZ]|[+-][0-9]{2}(:?[0-9]{2}){0,2})$') THEN epoch(CAST(upper(trim(CAST(event_time AS VARCHAR))) AS TIMESTAMPTZ))
    ELSE epoch(CAST(event_time AS TIMESTAMP))
END
) / 60, 0.5), 3) AS event_time_loaded_at_lag_quantile_0_5_minutes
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
