/* 01_raw.sql -- landing table, staging table, and the MERGE that makes reruns safe. */

IF OBJECT_ID('raw.service_requests') IS NULL
CREATE TABLE raw.service_requests (
    unique_key                      VARCHAR(20)   NOT NULL PRIMARY KEY,
    created_date                    DATETIME2(0)  NULL,
    closed_date                     DATETIME2(0)  NULL,
    due_date                        DATETIME2(0)  NULL,
    resolution_action_updated_date  DATETIME2(0)  NULL,
    agency                          VARCHAR(30)   NULL,
    agency_name                     VARCHAR(255)  NULL,
    complaint_type                  VARCHAR(255)  NULL,
    descriptor                      VARCHAR(255)  NULL,
    location_type                   VARCHAR(100)  NULL,
    incident_zip                    VARCHAR(10)   NULL,
    incident_address                VARCHAR(255)  NULL,
    city                            VARCHAR(100)  NULL,
    borough                         VARCHAR(50)   NULL,
    community_board                 VARCHAR(50)   NULL,
    open_data_channel_type          VARCHAR(30)   NULL,
    status                          VARCHAR(50)   NULL,
    resolution_description          NVARCHAR(4000) NULL,
    latitude                        FLOAT         NULL,
    longitude                       FLOAT         NULL,
    ingested_at                     DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at                      DATETIME2(0)  NULL
);
GO

/* Staging mirrors raw but has no PK -- the API can hand us the same key twice
   across a lookback window, so dedupe happens in the MERGE, not on insert. */
IF OBJECT_ID('raw.service_requests_stg') IS NULL
SELECT TOP (0)
       unique_key, created_date, closed_date, due_date, resolution_action_updated_date,
       agency, agency_name, complaint_type, descriptor, location_type,
       incident_zip, incident_address, city, borough, community_board,
       open_data_channel_type, status, resolution_description, latitude, longitude
INTO   raw.service_requests_stg
FROM   raw.service_requests;
GO

CREATE INDEX ix_sr_created  ON raw.service_requests (created_date) WHERE created_date IS NOT NULL;
GO
CREATE INDEX ix_sr_agency   ON raw.service_requests (agency, created_date);
GO
CREATE INDEX ix_sr_status   ON raw.service_requests (status) INCLUDE (created_date, closed_date);
GO

/* ------------------------------------------------------------------ */
CREATE OR ALTER PROCEDURE raw.usp_merge_service_requests
AS
BEGIN
    SET NOCOUNT ON;

    /* Keep one row per unique_key: the most recently touched version.
       Socrata can return an older snapshot on an earlier page of a lookback pull. */
    WITH deduped AS (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY unique_key
                   ORDER BY COALESCE(resolution_action_updated_date, closed_date,
                                     created_date) DESC
               ) AS rn
        FROM raw.service_requests_stg
    )
    MERGE raw.service_requests AS tgt
    USING (SELECT * FROM deduped WHERE rn = 1) AS src
       ON tgt.unique_key = src.unique_key
    WHEN MATCHED THEN UPDATE SET
        tgt.created_date                   = src.created_date,
        tgt.closed_date                    = src.closed_date,
        tgt.due_date                       = src.due_date,
        tgt.resolution_action_updated_date = src.resolution_action_updated_date,
        tgt.agency                         = src.agency,
        tgt.agency_name                    = src.agency_name,
        tgt.complaint_type                 = src.complaint_type,
        tgt.descriptor                     = src.descriptor,
        tgt.location_type                  = src.location_type,
        tgt.incident_zip                   = src.incident_zip,
        tgt.incident_address               = src.incident_address,
        tgt.city                           = src.city,
        tgt.borough                        = src.borough,
        tgt.community_board                = src.community_board,
        tgt.open_data_channel_type         = src.open_data_channel_type,
        tgt.status                         = src.status,
        tgt.resolution_description         = src.resolution_description,
        tgt.latitude                       = src.latitude,
        tgt.longitude                      = src.longitude,
        tgt.updated_at                     = SYSUTCDATETIME()
    WHEN NOT MATCHED BY TARGET THEN INSERT (
        unique_key, created_date, closed_date, due_date, resolution_action_updated_date,
        agency, agency_name, complaint_type, descriptor, location_type,
        incident_zip, incident_address, city, borough, community_board,
        open_data_channel_type, status, resolution_description, latitude, longitude
    ) VALUES (
        src.unique_key, src.created_date, src.closed_date, src.due_date,
        src.resolution_action_updated_date, src.agency, src.agency_name,
        src.complaint_type, src.descriptor, src.location_type, src.incident_zip,
        src.incident_address, src.city, src.borough, src.community_board,
        src.open_data_channel_type, src.status, src.resolution_description,
        src.latitude, src.longitude
    );

    TRUNCATE TABLE raw.service_requests_stg;
END
GO
