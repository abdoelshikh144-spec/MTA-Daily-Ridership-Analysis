/*
  MTA Data Warehouse - Post-load validation queries
  Run in SSMS against database [mta] after mta_dw_etl.py --all.
  These queries report actual values from your local SQL Server; no sample
  figures are hard-coded.
*/

USE [mta];
GO

/* 1) Row counts for each dimension, fact and accessibility staging table. */
SELECT 'DimFeed' AS object_name, COUNT_BIG(*) AS row_count FROM dw.DimFeed
UNION ALL SELECT 'DimAgency', COUNT_BIG(*) FROM dw.DimAgency
UNION ALL SELECT 'DimRoute', COUNT_BIG(*) FROM dw.DimRoute
UNION ALL SELECT 'DimStation', COUNT_BIG(*) FROM dw.DimStation
UNION ALL SELECT 'DimService', COUNT_BIG(*) FROM dw.DimService
UNION ALL SELECT 'DimTrip', COUNT_BIG(*) FROM dw.DimTrip
UNION ALL SELECT 'DimDate', COUNT_BIG(*) FROM dw.DimDate
UNION ALL SELECT 'DimTime', COUNT_BIG(*) FROM dw.DimTime
UNION ALL SELECT 'DimRealtimeSource', COUNT_BIG(*) FROM dw.DimRealtimeSource
UNION ALL SELECT 'DimAlertType', COUNT_BIG(*) FROM dw.DimAlertType
UNION ALL SELECT 'FactScheduledStop', COUNT_BIG(*) FROM dw.FactScheduledStop
UNION ALL SELECT 'FactTripUpdate', COUNT_BIG(*) FROM dw.FactTripUpdate
UNION ALL SELECT 'FactServiceAlert', COUNT_BIG(*) FROM dw.FactServiceAlert
UNION ALL SELECT 'StageAccessibilityOutage', COUNT_BIG(*) FROM dw.StageAccessibilityOutage
ORDER BY object_name;
GO

/* 2) Check how much real-time data has enough fields to calculate delay. */
SELECT
    COUNT_BIG(*) AS total_trip_update_rows,
    SUM(CASE WHEN arrival_delay_seconds IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_arrival_delay,
    SUM(CASE WHEN departure_delay_seconds IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_departure_delay,
    CAST(100.0 * SUM(CASE WHEN arrival_delay_seconds IS NOT NULL THEN 1 ELSE 0 END)
         / NULLIF(COUNT_BIG(*), 0) AS DECIMAL(6,2)) AS arrival_delay_coverage_pct,
    AVG(CAST(arrival_delay_seconds AS FLOAT)) AS average_arrival_delay_seconds,
    AVG(CAST(departure_delay_seconds AS FLOAT)) AS average_departure_delay_seconds
FROM dw.FactTripUpdate;
GO

/* 3) Coverage by MTA feed/source. */
SELECT
    src.source_name,
    fd.feed_code,
    COUNT_BIG(*) AS observation_rows,
    SUM(CASE WHEN f.arrival_delay_seconds IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_arrival_delay,
    MIN(f.feed_timestamp_utc) AS first_feed_timestamp_utc,
    MAX(f.feed_timestamp_utc) AS latest_feed_timestamp_utc
FROM dw.FactTripUpdate AS f
JOIN dw.DimRealtimeSource AS src ON src.source_key = f.source_key
LEFT JOIN dw.DimFeed AS fd ON fd.feed_key = f.feed_key
GROUP BY src.source_name, fd.feed_code
ORDER BY src.source_name, fd.feed_code;
GO

/* 4) Current-state delay by route. Uses latest observation per trip + stop. */
SELECT
    feed_code,
    route_id,
    route_short_name,
    COUNT_BIG(*) AS latest_stop_observations,
    AVG(CAST(arrival_delay_minutes AS FLOAT)) AS average_arrival_delay_minutes,
    SUM(CASE WHEN arrival_delay_seconds > 300 THEN 1 ELSE 0 END) AS observations_over_5_minutes
FROM dw.vw_BI_LatestTripUpdates
GROUP BY feed_code, route_id, route_short_name
ORDER BY average_arrival_delay_minutes DESC;
GO

/* 5) Alert volume by effect and cause. This counts snapshot observations. */
SELECT
    cause,
    effect,
    COUNT_BIG(*) AS alert_snapshot_observations,
    COUNT(DISTINCT alert_id) AS distinct_alert_ids
FROM dw.vw_BI_ServiceAlerts
GROUP BY cause, effect
ORDER BY alert_snapshot_observations DESC;
GO

/* 6) Latest records in the prepared BI views. */
SELECT TOP (25) *
FROM dw.vw_BI_LatestTripUpdates
ORDER BY feed_timestamp_utc DESC;
GO

SELECT TOP (25) *
FROM dw.vw_BI_ServiceAlerts
ORDER BY feed_timestamp_utc DESC;
GO

/* 7) Inspect real elevator/escalator XML attributes before dimensional modelling. */
SELECT TOP (10)
    snapshot_id,
    collected_at_utc,
    source_file,
    row_hash,
    payload_json
FROM dw.StageAccessibilityOutage
ORDER BY imported_at_utc DESC;
GO
