-- Dimensions. Sites and roles get surrogate keys; their natural keys stay unique.
-- dim_date uses the yyyymmdd integer as its key, the usual choice for a date dimension.

CREATE TABLE dw.dim_date (
    date_key      INT         NOT NULL CONSTRAINT pk_dim_date PRIMARY KEY,
    calendar_date DATE        NOT NULL CONSTRAINT uq_dim_date_calendar_date UNIQUE,
    [year]        SMALLINT    NOT NULL,
    [quarter]     TINYINT     NOT NULL,
    [month]       TINYINT     NOT NULL,
    month_name    VARCHAR(10) NOT NULL,
    day_of_month  TINYINT     NOT NULL,
    day_of_week   TINYINT     NOT NULL,  -- ISO weekday, 1 = Monday
    day_name      VARCHAR(10) NOT NULL,
    iso_week      TINYINT     NOT NULL,
    is_weekend    BIT         NOT NULL,
    CONSTRAINT ck_dim_date_day_of_week CHECK (day_of_week BETWEEN 1 AND 7)
);
GO

CREATE TABLE dw.dim_site (
    site_key   INT IDENTITY(1, 1) NOT NULL CONSTRAINT pk_dim_site PRIMARY KEY,
    site_id    VARCHAR(10)   NOT NULL CONSTRAINT uq_dim_site_site_id UNIQUE,
    site_name  NVARCHAR(100) NOT NULL,
    city       NVARCHAR(60)  NULL,
    region     NVARCHAR(60)  NULL,
    seats      SMALLINT      NULL,
    opened_on  DATE          NULL,
    updated_at DATETIME2(0)  NOT NULL CONSTRAINT df_dim_site_updated_at DEFAULT SYSUTCDATETIME()
);
GO

CREATE TABLE dw.dim_role (
    role_key            INT IDENTITY(1, 1) NOT NULL CONSTRAINT pk_dim_role PRIMARY KEY,
    role_code           VARCHAR(20)  NOT NULL CONSTRAINT uq_dim_role_role_code UNIQUE,
    role_name           NVARCHAR(60) NOT NULL,
    department          NVARCHAR(30) NULL,
    default_hourly_rate DECIMAL(8, 2) NOT NULL,
    updated_at          DATETIME2(0) NOT NULL CONSTRAINT df_dim_role_updated_at DEFAULT SYSUTCDATETIME()
);
GO
