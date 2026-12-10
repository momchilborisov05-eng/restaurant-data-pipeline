-- Reporting views: the star schema joined back to readable names.

CREATE OR ALTER VIEW dw.vw_site_daily_kpis
AS
SELECT
    d.calendar_date AS business_date,
    d.day_name,
    d.is_weekend,
    s.site_id,
    s.site_name,
    s.region,
    f.order_count,
    f.covers,
    f.gross_sales,
    f.discount_amount,
    f.refund_amount,
    f.net_sales,
    f.void_count,
    f.void_amount,
    f.shift_count,
    f.labour_hours,
    f.labour_cost,
    f.labour_cost_pct,
    f.sales_per_labour_hour
FROM dw.fact_daily_site_kpis AS f
JOIN dw.dim_date AS d ON d.date_key = f.date_key
JOIN dw.dim_site AS s ON s.site_key = f.site_key;
GO

-- Weekly totals per site (ISO weeks, Monday to Sunday). The two ratios are computed
-- from the weekly sums, not averaged from the daily ratios.
CREATE OR ALTER VIEW dw.vw_site_weekly_kpis
AS
SELECT
    DATEADD(DAY, 1 - d.day_of_week, d.calendar_date) AS week_start,
    s.site_id,
    s.site_name,
    COUNT(*) AS trading_days,
    SUM(f.order_count) AS order_count,
    SUM(f.covers) AS covers,
    SUM(f.net_sales) AS net_sales,
    SUM(f.labour_hours) AS labour_hours,
    SUM(f.labour_cost) AS labour_cost,
    CAST(CASE WHEN SUM(f.net_sales) > 0
              THEN ROUND(SUM(f.labour_cost) * 100 / SUM(f.net_sales), 2) END AS DECIMAL(9, 2))
        AS labour_cost_pct,
    CAST(CASE WHEN SUM(f.labour_hours) > 0
              THEN ROUND(SUM(f.net_sales) / SUM(f.labour_hours), 2) END AS DECIMAL(12, 2))
        AS sales_per_labour_hour
FROM dw.fact_daily_site_kpis AS f
JOIN dw.dim_date AS d ON d.date_key = f.date_key
JOIN dw.dim_site AS s ON s.site_key = f.site_key
GROUP BY DATEADD(DAY, 1 - d.day_of_week, d.calendar_date), s.site_id, s.site_name;
GO
