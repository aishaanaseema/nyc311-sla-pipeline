/* 00_schema.sql -- schemas and operational tables. Idempotent. */

IF SCHEMA_ID('raw') IS NULL EXEC('CREATE SCHEMA raw');
GO
IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
GO
IF SCHEMA_ID('dw')  IS NULL EXEC('CREATE SCHEMA dw');
GO
IF SCHEMA_ID('ops') IS NULL EXEC('CREATE SCHEMA ops');
GO

/* ---- watermark: one row per source, holds max created_date successfully loaded ---- */
IF OBJECT_ID('ops.watermark') IS NULL
CREATE TABLE ops.watermark (
    source_name  VARCHAR(100)  NOT NULL PRIMARY KEY,
    last_value   DATETIME2(0)  NOT NULL,
    updated_at   DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

/* ---- run log: every pipeline step writes start/end, row counts, errors ---- */
IF OBJECT_ID('ops.pipeline_run') IS NULL
CREATE TABLE ops.pipeline_run (
    run_id        INT IDENTITY(1,1) PRIMARY KEY,
    step_name     VARCHAR(50)   NOT NULL,
    status        VARCHAR(20)   NOT NULL,   -- running | success | failed
    rows_affected INT           NULL,
    message       NVARCHAR(2000) NULL,
    started_at    DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    ended_at      DATETIME2(0)  NULL
);
GO

/* ---- drift monitor: daily snapshot of headline metrics to catch silent breakage ---- */
IF OBJECT_ID('ops.daily_metrics') IS NULL
CREATE TABLE ops.daily_metrics (
    metric_date       DATE         NOT NULL,
    metric_name       VARCHAR(100) NOT NULL,
    metric_value      DECIMAL(18,6) NOT NULL,
    captured_at       DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_daily_metrics PRIMARY KEY (metric_date, metric_name)
);
GO
