-- Facts at two grains: site x business date, and site x role x business date.

CREATE TABLE dw.fact_daily_site_kpis (
    date_key              INT            NOT NULL CONSTRAINT fk_fact_daily_date REFERENCES dw.dim_date (date_key),
    site_key              INT            NOT NULL CONSTRAINT fk_fact_daily_site REFERENCES dw.dim_site (site_key),
    order_count           INT            NOT NULL,
    covers                INT            NOT NULL,
    gross_sales           DECIMAL(14, 2) NOT NULL,
    discount_amount       DECIMAL(14, 2) NOT NULL,
    refund_amount         DECIMAL(14, 2) NOT NULL,
    net_sales             DECIMAL(14, 2) NOT NULL,
    void_count            INT            NOT NULL,
    void_amount           DECIMAL(14, 2) NOT NULL,
    shift_count           INT            NOT NULL,
    labour_hours          DECIMAL(10, 2) NOT NULL,
    labour_cost           DECIMAL(14, 2) NOT NULL,
    labour_cost_pct       DECIMAL(9, 2)  NULL,  -- NULL when net_sales <= 0
    sales_per_labour_hour DECIMAL(12, 2) NULL,  -- NULL when there are no labour hours
    loaded_at             DATETIME2(0)   NOT NULL CONSTRAINT df_fact_daily_loaded_at DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_fact_daily_site_kpis PRIMARY KEY (date_key, site_key),
    CONSTRAINT ck_fact_daily_net_sales CHECK (net_sales = gross_sales - discount_amount - refund_amount)
);
GO

CREATE TABLE dw.fact_labour_by_role (
    date_key        INT            NOT NULL CONSTRAINT fk_fact_labour_date REFERENCES dw.dim_date (date_key),
    site_key        INT            NOT NULL CONSTRAINT fk_fact_labour_site REFERENCES dw.dim_site (site_key),
    role_key        INT            NOT NULL CONSTRAINT fk_fact_labour_role REFERENCES dw.dim_role (role_key),
    shift_count     INT            NOT NULL,
    employee_count  INT            NOT NULL,
    labour_hours    DECIMAL(10, 2) NOT NULL,
    labour_cost     DECIMAL(14, 2) NOT NULL,
    avg_hourly_rate DECIMAL(8, 2)  NULL,
    loaded_at       DATETIME2(0)   NOT NULL CONSTRAINT df_fact_labour_loaded_at DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_fact_labour_by_role PRIMARY KEY (date_key, site_key, role_key)
);
GO

-- One row per table per merge call: what was staged and what the MERGE changed.
CREATE TABLE dw.load_log (
    load_id        BIGINT IDENTITY(1, 1) NOT NULL CONSTRAINT pk_load_log PRIMARY KEY,
    procedure_name SYSNAME      NOT NULL,
    business_date  DATE         NULL,
    table_name     SYSNAME      NOT NULL,
    staged_rows    INT          NOT NULL,
    inserted       INT          NOT NULL,
    updated        INT          NOT NULL,
    deleted        INT          NOT NULL,
    loaded_at      DATETIME2(0) NOT NULL CONSTRAINT df_load_log_loaded_at DEFAULT SYSUTCDATETIME()
);
GO
