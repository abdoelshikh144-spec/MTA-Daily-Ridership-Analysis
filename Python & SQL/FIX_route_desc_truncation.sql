/* ============================================================
   Quick fix for: String data, right truncation: length 1442 buffer 1000
   Run this in SSMS against database `mta` if you don't want to
   replace the whole schema file. Safe to run more than once.
   ============================================================ */
USE mta;
GO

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

-- Verify (should show -1 = MAX for both):
SELECT t.name AS table_name, c.name AS column_name, c.max_length
FROM sys.columns c
JOIN sys.tables t ON t.object_id = c.object_id
WHERE t.schema_id = SCHEMA_ID(N'dw')
  AND t.name IN (N'DimRoute', N'DimStation')
  AND c.name IN (N'route_desc', N'stop_desc');
