/*
    MTA Data Warehouse - Star Schema
    Target database: mta (same SQL Server database used by route.py and mta_pipeline.py)
    Objects are created in schema dw to keep the operational dbo tables unchanged.

    Run with SQL Server Management Studio or from mta_dw_etl.py.
*/

IF SCHEMA_ID(N'dw') IS NULL
    EXEC(N'CREATE SCHEMA dw');
GO

/* ------------------------------ DIMENSIONS ------------------------------ */
IF OBJECT_ID(N'dw.DimFeed', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimFeed (
        feed_key       INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimFeed PRIMARY KEY,
        feed_code      NVARCHAR(50) NOT NULL,
        feed_name      NVARCHAR(150) NOT NULL,
        feed_category  NVARCHAR(30) NOT NULL,
        CONSTRAINT UQ_DimFeed_FeedCode UNIQUE (feed_code)
    );
END;
GO

IF OBJECT_ID(N'dw.DimAgency', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimAgency (
        agency_key       INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimAgency PRIMARY KEY,
        feed_key         INT NOT NULL,
        agency_id        NVARCHAR(191) NULL,
        agency_name      NVARCHAR(255) NULL,
        agency_url       NVARCHAR(500) NULL,
        agency_timezone  NVARCHAR(100) NULL,
        agency_lang      NVARCHAR(30) NULL,
        agency_phone     NVARCHAR(100) NULL,
        CONSTRAINT FK_DimAgency_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key)
    );
    CREATE UNIQUE INDEX UX_DimAgency_NaturalKey
        ON dw.DimAgency(feed_key, agency_id)
        WHERE agency_id IS NOT NULL;
END;
GO

IF OBJECT_ID(N'dw.DimRoute', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimRoute (
        route_key         INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimRoute PRIMARY KEY,
        feed_key          INT NOT NULL,
        route_id          NVARCHAR(191) NOT NULL,
        agency_key        INT NULL,
        route_short_name  NVARCHAR(100) NULL,
        route_long_name   NVARCHAR(255) NULL,
        route_desc        NVARCHAR(MAX) NULL, -- GTFS free text; MTA route 5 desc is >700 chars, 500 truncated
        route_type        INT NULL,
        route_color       NVARCHAR(20) NULL,
        route_text_color  NVARCHAR(20) NULL,
        route_url         NVARCHAR(500) NULL,
        CONSTRAINT FK_DimRoute_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT FK_DimRoute_DimAgency FOREIGN KEY (agency_key) REFERENCES dw.DimAgency(agency_key),
        CONSTRAINT UQ_DimRoute_NaturalKey UNIQUE (feed_key, route_id)
    );
END;
GO

IF OBJECT_ID(N'dw.DimStation', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimStation (
        station_key         INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimStation PRIMARY KEY,
        feed_key            INT NOT NULL,
        stop_id             NVARCHAR(191) NOT NULL,
        stop_code           NVARCHAR(100) NULL,
        stop_name           NVARCHAR(255) NULL,
        stop_desc           NVARCHAR(MAX) NULL, -- GTFS free text; same truncation risk as route_desc
        stop_lat            FLOAT NULL,
        stop_lon            FLOAT NULL,
        zone_id             NVARCHAR(100) NULL,
        location_type       INT NULL,
        parent_station      NVARCHAR(191) NULL,
        wheelchair_boarding INT NULL,
        platform_code       NVARCHAR(100) NULL,
        CONSTRAINT FK_DimStation_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT UQ_DimStation_NaturalKey UNIQUE (feed_key, stop_id)
    );
END;
GO

IF OBJECT_ID(N'dw.DimService', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimService (
        service_key  INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimService PRIMARY KEY,
        feed_key     INT NOT NULL,
        service_id   NVARCHAR(191) NOT NULL,
        monday       BIT NULL,
        tuesday      BIT NULL,
        wednesday    BIT NULL,
        thursday     BIT NULL,
        friday       BIT NULL,
        saturday     BIT NULL,
        sunday       BIT NULL,
        start_date   DATE NULL,
        end_date     DATE NULL,
        CONSTRAINT FK_DimService_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT UQ_DimService_NaturalKey UNIQUE (feed_key, service_id)
    );
END;
GO

IF OBJECT_ID(N'dw.DimTrip', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimTrip (
        trip_key       BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimTrip PRIMARY KEY,
        feed_key       INT NOT NULL,
        trip_id        NVARCHAR(191) NOT NULL,
        route_key      INT NULL,
        service_key    INT NULL,
        trip_headsign  NVARCHAR(255) NULL,
        direction_id   INT NULL,
        block_id       NVARCHAR(191) NULL,
        shape_id       NVARCHAR(191) NULL,
        CONSTRAINT FK_DimTrip_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT FK_DimTrip_DimRoute FOREIGN KEY (route_key) REFERENCES dw.DimRoute(route_key),
        CONSTRAINT FK_DimTrip_DimService FOREIGN KEY (service_key) REFERENCES dw.DimService(service_key),
        CONSTRAINT UQ_DimTrip_NaturalKey UNIQUE (feed_key, trip_id)
    );
END;
GO

IF OBJECT_ID(N'dw.DimDate', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimDate (
        date_key      INT NOT NULL CONSTRAINT PK_DimDate PRIMARY KEY, -- YYYYMMDD
        full_date     DATE NOT NULL,
        calendar_year SMALLINT NOT NULL,
        quarter_num   TINYINT NOT NULL,
        month_num     TINYINT NOT NULL,
        month_name    NVARCHAR(20) NOT NULL,
        day_num       TINYINT NOT NULL,
        day_of_week   TINYINT NOT NULL, -- Monday=1 ... Sunday=7
        day_name      NVARCHAR(20) NOT NULL,
        is_weekend    BIT NOT NULL
    );
END;
GO

IF OBJECT_ID(N'dw.DimTime', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimTime (
        time_key      SMALLINT NOT NULL CONSTRAINT PK_DimTime PRIMARY KEY, -- HHMM
        time_value    CHAR(5) NOT NULL,
        hour_num      TINYINT NOT NULL,
        minute_num    TINYINT NOT NULL,
        day_period    NVARCHAR(20) NOT NULL
    );
END;
GO

IF OBJECT_ID(N'dw.DimRealtimeSource', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimRealtimeSource (
        source_key      INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimRealtimeSource PRIMARY KEY,
        source_name     NVARCHAR(100) NOT NULL,
        normalized_group NVARCHAR(50) NULL,
        source_category NVARCHAR(30) NOT NULL,
        CONSTRAINT UQ_DimRealtimeSource_Name UNIQUE (source_name)
    );
END;
GO

IF OBJECT_ID(N'dw.DimAlertType', N'U') IS NULL
BEGIN
    CREATE TABLE dw.DimAlertType (
        alert_type_key INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DimAlertType PRIMARY KEY,
        cause          NVARCHAR(100) NOT NULL,
        effect         NVARCHAR(100) NOT NULL,
        CONSTRAINT UQ_DimAlertType_CauseEffect UNIQUE (cause, effect)
    );
END;
GO

/* ------------------------------ FACT TABLES ----------------------------- */
IF OBJECT_ID(N'dw.FactScheduledStop', N'U') IS NULL
BEGIN
    CREATE TABLE dw.FactScheduledStop (
        scheduled_stop_key BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_FactScheduledStop PRIMARY KEY,
        feed_key           INT NOT NULL,
        route_key          INT NULL,
        trip_key           BIGINT NOT NULL,
        station_key        INT NOT NULL,
        service_key        INT NULL,
        stop_sequence      INT NOT NULL,
        arrival_time_text  NVARCHAR(16) NULL,
        departure_time_text NVARCHAR(16) NULL,
        arrival_seconds    INT NULL, -- seconds from service-day midnight; can exceed 86400
        departure_seconds  INT NULL,
        shape_dist_traveled FLOAT NULL,
        timepoint          INT NULL,
        CONSTRAINT FK_FactScheduledStop_DimFeed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT FK_FactScheduledStop_DimRoute FOREIGN KEY (route_key) REFERENCES dw.DimRoute(route_key),
        CONSTRAINT FK_FactScheduledStop_DimTrip FOREIGN KEY (trip_key) REFERENCES dw.DimTrip(trip_key),
        CONSTRAINT FK_FactScheduledStop_DimStation FOREIGN KEY (station_key) REFERENCES dw.DimStation(station_key),
        CONSTRAINT FK_FactScheduledStop_DimService FOREIGN KEY (service_key) REFERENCES dw.DimService(service_key)
    );
    CREATE UNIQUE INDEX UX_FactScheduledStop_Grain
        ON dw.FactScheduledStop(trip_key, stop_sequence);
END;
GO

IF OBJECT_ID(N'dw.FactTripUpdate', N'U') IS NULL
BEGIN
    CREATE TABLE dw.FactTripUpdate (
        trip_update_key       BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_FactTripUpdate PRIMARY KEY,
        source_key            INT NOT NULL,
        feed_key              INT NULL,
        route_key             INT NULL,
        trip_key              BIGINT NULL,
        station_key           INT NULL,
        date_key              INT NULL,
        time_key              SMALLINT NULL,
        source_name           NVARCHAR(100) NOT NULL,
        trip_id               NVARCHAR(191) NOT NULL,
        stop_id               NVARCHAR(191) NOT NULL,
        service_date          DATE NULL,
        feed_timestamp_utc    DATETIME2(0) NULL,
        collected_at_utc      DATETIME2(0) NULL,
        arrival_time_utc      DATETIME2(0) NULL,
        departure_time_utc    DATETIME2(0) NULL,
        scheduled_arrival_utc DATETIME2(0) NULL,
        scheduled_departure_utc DATETIME2(0) NULL,
        arrival_delay_seconds INT NULL,
        departure_delay_seconds INT NULL,
        snapshot_id           NVARCHAR(30) NULL,
        update_count          TINYINT NOT NULL CONSTRAINT DF_FactTripUpdate_Count DEFAULT (1),
        CONSTRAINT FK_FactTripUpdate_Source FOREIGN KEY (source_key) REFERENCES dw.DimRealtimeSource(source_key),
        CONSTRAINT FK_FactTripUpdate_Feed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT FK_FactTripUpdate_Route FOREIGN KEY (route_key) REFERENCES dw.DimRoute(route_key),
        CONSTRAINT FK_FactTripUpdate_Trip FOREIGN KEY (trip_key) REFERENCES dw.DimTrip(trip_key),
        CONSTRAINT FK_FactTripUpdate_Station FOREIGN KEY (station_key) REFERENCES dw.DimStation(station_key),
        CONSTRAINT FK_FactTripUpdate_Date FOREIGN KEY (date_key) REFERENCES dw.DimDate(date_key),
        CONSTRAINT FK_FactTripUpdate_Time FOREIGN KEY (time_key) REFERENCES dw.DimTime(time_key)
    );
END;
GO

IF OBJECT_ID(N'dw.FactServiceAlert', N'U') IS NULL
BEGIN
    CREATE TABLE dw.FactServiceAlert (
        service_alert_key  BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_FactServiceAlert PRIMARY KEY,
        source_key         INT NOT NULL,
        feed_key           INT NULL,
        route_key          INT NULL,
        station_key        INT NULL,
        alert_type_key     INT NULL,
        date_key           INT NULL,
        time_key           SMALLINT NULL,
        alert_id           NVARCHAR(191) NOT NULL,
        route_id           NVARCHAR(191) NULL,
        stop_id            NVARCHAR(191) NULL,
        feed_timestamp_utc DATETIME2(0) NULL,
        active_start_utc   DATETIME2(0) NULL,
        active_end_utc     DATETIME2(0) NULL,
        header_text        NVARCHAR(MAX) NULL,
        description_text   NVARCHAR(MAX) NULL,
        snapshot_id        NVARCHAR(30) NULL,
        collected_at_utc   DATETIME2(0) NULL,
        alert_count        TINYINT NOT NULL CONSTRAINT DF_FactServiceAlert_Count DEFAULT (1),
        CONSTRAINT FK_FactServiceAlert_Source FOREIGN KEY (source_key) REFERENCES dw.DimRealtimeSource(source_key),
        CONSTRAINT FK_FactServiceAlert_Feed FOREIGN KEY (feed_key) REFERENCES dw.DimFeed(feed_key),
        CONSTRAINT FK_FactServiceAlert_Route FOREIGN KEY (route_key) REFERENCES dw.DimRoute(route_key),
        CONSTRAINT FK_FactServiceAlert_Station FOREIGN KEY (station_key) REFERENCES dw.DimStation(station_key),
        CONSTRAINT FK_FactServiceAlert_Type FOREIGN KEY (alert_type_key) REFERENCES dw.DimAlertType(alert_type_key),
        CONSTRAINT FK_FactServiceAlert_Date FOREIGN KEY (date_key) REFERENCES dw.DimDate(date_key),
        CONSTRAINT FK_FactServiceAlert_Time FOREIGN KEY (time_key) REFERENCES dw.DimTime(time_key)
    );
END;
GO

/*
  Elevator/escalator XML currently has dynamic columns. Store it safely in a
  landing/staging table first. Create a dimensional FactAccessibilityOutage
  only after the real XML field names and business key are inspected.
*/
IF OBJECT_ID(N'dw.StageAccessibilityOutage', N'U') IS NULL
BEGIN
    CREATE TABLE dw.StageAccessibilityOutage (
        outage_stage_key BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_StageAccessibilityOutage PRIMARY KEY,
        snapshot_id      NVARCHAR(30) NULL,
        collected_at_utc DATETIME2(0) NULL,
        source_file      NVARCHAR(500) NULL,
        row_hash         CHAR(64) NOT NULL,
        payload_json     NVARCHAR(MAX) NOT NULL,
        imported_at_utc  DATETIME2(0) NOT NULL CONSTRAINT DF_StageAccessibilityOutage_Imported DEFAULT (SYSUTCDATETIME())
    );
    CREATE INDEX IX_StageAccessibilityOutage_Snapshot
        ON dw.StageAccessibilityOutage(snapshot_id);
END;
GO


/* ------------------------- MIGRATION: truncation fix ------------------------- */
/* Fixes: String data, right truncation: length 1442 buffer 1000 (route_desc).
   Old dw.DimRoute.route_desc was NVARCHAR(500) (=1000 bytes). MTA route 5's
   route_desc is ~1442 bytes, so the whole DimRoute batch was rejected.
   This block widens existing tables in place (no data loss, no index on
   these columns, so ALTER is safe). It is a no-op on fresh installs. */
IF EXISTS (SELECT 1 FROM sys.columns
           WHERE object_id = OBJECT_ID(N'dw.DimRoute')
             AND name = N'route_desc' AND max_length <> -1)
    ALTER TABLE dw.DimRoute ALTER COLUMN route_desc NVARCHAR(MAX) NULL;
GO

IF EXISTS (SELECT 1 FROM sys.columns
           WHERE object_id = OBJECT_ID(N'dw.DimStation')
             AND name = N'stop_desc' AND max_length <> -1)
    ALTER TABLE dw.DimStation ALTER COLUMN stop_desc NVARCHAR(MAX) NULL;
GO

/* ------------------------------ BI VIEWS --------------------------------- */
IF OBJECT_ID(N'dw.vw_BI_ScheduledStops', N'V') IS NOT NULL
    DROP VIEW dw.vw_BI_ScheduledStops;
GO
CREATE VIEW dw.vw_BI_ScheduledStops AS
SELECT
    f.scheduled_stop_key,
    fd.feed_code,
    r.route_id,
    r.route_short_name,
    r.route_long_name,
    t.trip_id,
    t.trip_headsign,
    t.direction_id,
    s.stop_id,
    s.stop_name,
    s.stop_lat,
    s.stop_lon,
    sv.service_id,
    f.stop_sequence,
    f.arrival_time_text,
    f.departure_time_text,
    f.arrival_seconds,
    f.departure_seconds,
    CAST(f.arrival_seconds / 60.0 AS DECIMAL(10,2)) AS scheduled_arrival_minutes_from_service_start,
    CAST(f.departure_seconds / 60.0 AS DECIMAL(10,2)) AS scheduled_departure_minutes_from_service_start
FROM dw.FactScheduledStop f
JOIN dw.DimFeed fd ON fd.feed_key = f.feed_key
LEFT JOIN dw.DimRoute r ON r.route_key = f.route_key
JOIN dw.DimTrip t ON t.trip_key = f.trip_key
JOIN dw.DimStation s ON s.station_key = f.station_key
LEFT JOIN dw.DimService sv ON sv.service_key = f.service_key;
GO

IF OBJECT_ID(N'dw.vw_BI_TripUpdates', N'V') IS NOT NULL
    DROP VIEW dw.vw_BI_TripUpdates;
GO
CREATE VIEW dw.vw_BI_TripUpdates AS
SELECT
    f.trip_update_key,
    f.snapshot_id,
    src.source_name,
    fd.feed_code,
    r.route_id,
    r.route_short_name,
    r.route_long_name,
    t.trip_id,
    t.trip_headsign,
    s.stop_id,
    s.stop_name,
    d.full_date AS update_date,
    tm.time_value AS update_time,
    f.service_date,
    f.feed_timestamp_utc,
    f.collected_at_utc,
    f.arrival_time_utc,
    f.departure_time_utc,
    f.scheduled_arrival_utc,
    f.scheduled_departure_utc,
    f.arrival_delay_seconds,
    f.departure_delay_seconds,
    CAST(f.arrival_delay_seconds / 60.0 AS DECIMAL(10,2)) AS arrival_delay_minutes,
    CAST(f.departure_delay_seconds / 60.0 AS DECIMAL(10,2)) AS departure_delay_minutes,
    f.update_count
FROM dw.FactTripUpdate f
JOIN dw.DimRealtimeSource src ON src.source_key = f.source_key
LEFT JOIN dw.DimFeed fd ON fd.feed_key = f.feed_key
LEFT JOIN dw.DimRoute r ON r.route_key = f.route_key
LEFT JOIN dw.DimTrip t ON t.trip_key = f.trip_key
LEFT JOIN dw.DimStation s ON s.station_key = f.station_key
LEFT JOIN dw.DimDate d ON d.date_key = f.date_key
LEFT JOIN dw.DimTime tm ON tm.time_key = f.time_key;
GO

IF OBJECT_ID(N'dw.vw_BI_ServiceAlerts', N'V') IS NOT NULL
    DROP VIEW dw.vw_BI_ServiceAlerts;
GO
CREATE VIEW dw.vw_BI_ServiceAlerts AS
SELECT
    f.service_alert_key,
    f.alert_id, -- needed by MTA_DW_Validation.sql query 5 (COUNT DISTINCT alert_id)
    f.snapshot_id,
    src.source_name,
    r.route_id,
    r.route_short_name,
    r.route_long_name,
    s.stop_id,
    s.stop_name,
    at.cause,
    at.effect,
    d.full_date AS alert_seen_date,
    tm.time_value AS alert_seen_time,
    f.feed_timestamp_utc,
    f.active_start_utc,
    f.active_end_utc,
    CASE WHEN f.active_start_utc IS NOT NULL AND f.active_end_utc IS NOT NULL
         THEN DATEDIFF(MINUTE, f.active_start_utc, f.active_end_utc) END AS active_duration_minutes,
    f.header_text,
    f.description_text,
    f.alert_count
FROM dw.FactServiceAlert f
JOIN dw.DimRealtimeSource src ON src.source_key = f.source_key
LEFT JOIN dw.DimRoute r ON r.route_key = f.route_key
LEFT JOIN dw.DimStation s ON s.station_key = f.station_key
LEFT JOIN dw.DimAlertType at ON at.alert_type_key = f.alert_type_key
LEFT JOIN dw.DimDate d ON d.date_key = f.date_key
LEFT JOIN dw.DimTime tm ON tm.time_key = f.time_key;
GO

/* Useful nonclustered indexes for BI filtering and joining. */
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_FactTripUpdate_DateRoute' AND object_id = OBJECT_ID(N'dw.FactTripUpdate'))
    CREATE INDEX IX_FactTripUpdate_DateRoute ON dw.FactTripUpdate(date_key, route_key) INCLUDE (arrival_delay_seconds, departure_delay_seconds, source_key);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_FactServiceAlert_DateType' AND object_id = OBJECT_ID(N'dw.FactServiceAlert'))
    CREATE INDEX IX_FactServiceAlert_DateType ON dw.FactServiceAlert(date_key, alert_type_key) INCLUDE (route_key, station_key);
GO

/* Latest available observation for each source + trip + stop.
   Use this view for current-state KPIs to avoid weighting trips that appeared
   in more snapshots more heavily. Use vw_BI_TripUpdates for historical trends.
*/
IF OBJECT_ID(N'dw.vw_BI_LatestTripUpdates', N'V') IS NOT NULL
    DROP VIEW dw.vw_BI_LatestTripUpdates;
GO
CREATE VIEW dw.vw_BI_LatestTripUpdates AS
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY source_name, trip_id, stop_id
        ORDER BY feed_timestamp_utc DESC, trip_update_key DESC
    ) AS rn
    FROM dw.FactTripUpdate
)
SELECT
    f.trip_update_key,
    src.source_name,
    fd.feed_code,
    r.route_id,
    r.route_short_name,
    r.route_long_name,
    t.trip_id,
    t.trip_headsign,
    s.stop_id,
    s.stop_name,
    d.full_date AS update_date,
    tm.time_value AS update_time,
    f.service_date,
    f.feed_timestamp_utc,
    f.arrival_time_utc,
    f.departure_time_utc,
    f.scheduled_arrival_utc,
    f.scheduled_departure_utc,
    f.arrival_delay_seconds,
    f.departure_delay_seconds,
    CAST(f.arrival_delay_seconds / 60.0 AS DECIMAL(10,2)) AS arrival_delay_minutes,
    CAST(f.departure_delay_seconds / 60.0 AS DECIMAL(10,2)) AS departure_delay_minutes
FROM ranked f
JOIN dw.DimRealtimeSource src ON src.source_key = f.source_key
LEFT JOIN dw.DimFeed fd ON fd.feed_key = f.feed_key
LEFT JOIN dw.DimRoute r ON r.route_key = f.route_key
LEFT JOIN dw.DimTrip t ON t.trip_key = f.trip_key
LEFT JOIN dw.DimStation s ON s.station_key = f.station_key
LEFT JOIN dw.DimDate d ON d.date_key = f.date_key
LEFT JOIN dw.DimTime tm ON tm.time_key = f.time_key
WHERE f.rn = 1;
GO
