-- Staging tables: same columns as gold, natural keys instead of surrogate keys,
-- everything nullable so a bad row reaches the merge procedure and fails there
-- with a clear error rather than half-way through a JDBC batch.

CREATE TABLE stg.dim_date (
    date_key      INT          NULL,
    calendar_date DATE         NULL,
    [year]        SMALLINT     NULL,
    [quarter]     TINYINT      NULL,
    [month]       TINYINT      NULL,
    month_name    NVARCHAR(20) NULL,
    day_of_month  TINYINT      NULL,
    day_of_week   TINYINT      NULL,
    day_name      NVARCHAR(20) NULL,
    iso_week      TINYINT      NULL,
    is_weekend    BIT          NULL
);
GO

CREATE TABLE stg.dim_site (
    site_id   NVARCHAR(20)  NULL,
    site_name NVARCHAR(200) NULL,
    city      NVARCHAR(200) NULL,
    region    NVARCHAR(200) NULL,
    seats     SMALLINT      NULL,
    opened_on DATE          NULL
);
GO

CREATE TABLE stg.dim_role (
    role_code           NVARCHAR(40)  NULL,
    role_name           NVARCHAR(200) NULL,
    department          NVARCHAR(200) NULL,
    default_hourly_rate DECIMAL(8, 2) NULL
);
GO

CREATE TABLE stg.fact_daily_site_kpis (
    business_date         DATE           NULL,
    site_id               NVARCHAR(20)   NULL,
    order_count           INT            NULL,
    covers                INT            NULL,
    gross_sales           DECIMAL(14, 2) NULL,
    discount_amount       DECIMAL(14, 2) NULL,
    refund_amount         DECIMAL(14, 2) NULL,
    net_sales             DECIMAL(14, 2) NULL,
    void_count            INT            NULL,
    void_amount           DECIMAL(14, 2) NULL,
    shift_count           INT            NULL,
    labour_hours          DECIMAL(10, 2) NULL,
    labour_cost           DECIMAL(14, 2) NULL,
    labour_cost_pct       DECIMAL(9, 2)  NULL,
    sales_per_labour_hour DECIMAL(12, 2) NULL
);
GO

CREATE TABLE stg.fact_labour_by_role (
    business_date   DATE           NULL,
    site_id         NVARCHAR(20)   NULL,
    role_code       NVARCHAR(40)   NULL,
    shift_count     INT            NULL,
    employee_count  INT            NULL,
    labour_hours    DECIMAL(10, 2) NULL,
    labour_cost     DECIMAL(14, 2) NULL,
    avg_hourly_rate DECIMAL(8, 2)  NULL
);
GO
