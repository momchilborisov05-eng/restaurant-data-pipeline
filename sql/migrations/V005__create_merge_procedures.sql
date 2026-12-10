-- Merge procedures: move staged gold rows into the dw star schema.
--
-- Both procedures run in a single transaction (XACT_ABORT ON, TRY/CATCH, THROW), so a
-- load either lands completely or not at all. A row is only updated when one of its
-- values really changed (the EXISTS ... EXCEPT test also treats two NULLs as equal),
-- so loading the same data twice reports zero inserts, updates and deletes.
-- Each call writes its counts to dw.load_log and returns them as a result set:
-- table_name, inserted, updated, deleted, staged_rows.

CREATE OR ALTER PROCEDURE dw.usp_merge_dimensions
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @changes TABLE (table_name SYSNAME NOT NULL, merge_action NVARCHAR(10) NOT NULL);
    DECLARE @summary TABLE (
        table_name  SYSNAME NOT NULL,
        staged_rows INT     NOT NULL,
        inserted    INT     NOT NULL,
        updated     INT     NOT NULL,
        deleted     INT     NOT NULL
    );
    DECLARE @staged_date INT = (SELECT COUNT(*) FROM stg.dim_date);
    DECLARE @staged_site INT = (SELECT COUNT(*) FROM stg.dim_site);
    DECLARE @staged_role INT = (SELECT COUNT(*) FROM stg.dim_role);

    BEGIN TRY
        BEGIN TRANSACTION;

        MERGE dw.dim_date AS t
        USING stg.dim_date AS s
            ON t.date_key = s.date_key
        WHEN MATCHED AND EXISTS (
            SELECT s.calendar_date, s.[year], s.[quarter], s.[month], s.month_name, s.day_of_month,
                   s.day_of_week, s.day_name, s.iso_week, s.is_weekend
            EXCEPT
            SELECT t.calendar_date, t.[year], t.[quarter], t.[month], t.month_name, t.day_of_month,
                   t.day_of_week, t.day_name, t.iso_week, t.is_weekend
        ) THEN
            UPDATE SET
                calendar_date = s.calendar_date,
                [year] = s.[year],
                [quarter] = s.[quarter],
                [month] = s.[month],
                month_name = s.month_name,
                day_of_month = s.day_of_month,
                day_of_week = s.day_of_week,
                day_name = s.day_name,
                iso_week = s.iso_week,
                is_weekend = s.is_weekend
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (date_key, calendar_date, [year], [quarter], [month], month_name, day_of_month,
                    day_of_week, day_name, iso_week, is_weekend)
            VALUES (s.date_key, s.calendar_date, s.[year], s.[quarter], s.[month], s.month_name,
                    s.day_of_month, s.day_of_week, s.day_name, s.iso_week, s.is_weekend)
        OUTPUT N'dw.dim_date', $action INTO @changes (table_name, merge_action);

        MERGE dw.dim_site AS t
        USING stg.dim_site AS s
            ON t.site_id = s.site_id
        WHEN MATCHED AND EXISTS (
            SELECT s.site_name, s.city, s.region, s.seats, s.opened_on
            EXCEPT
            SELECT t.site_name, t.city, t.region, t.seats, t.opened_on
        ) THEN
            UPDATE SET
                site_name = s.site_name,
                city = s.city,
                region = s.region,
                seats = s.seats,
                opened_on = s.opened_on,
                updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (site_id, site_name, city, region, seats, opened_on)
            VALUES (s.site_id, s.site_name, s.city, s.region, s.seats, s.opened_on)
        OUTPUT N'dw.dim_site', $action INTO @changes (table_name, merge_action);

        MERGE dw.dim_role AS t
        USING stg.dim_role AS s
            ON t.role_code = s.role_code
        WHEN MATCHED AND EXISTS (
            SELECT s.role_name, s.department, s.default_hourly_rate
            EXCEPT
            SELECT t.role_name, t.department, t.default_hourly_rate
        ) THEN
            UPDATE SET
                role_name = s.role_name,
                department = s.department,
                default_hourly_rate = s.default_hourly_rate,
                updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (role_code, role_name, department, default_hourly_rate)
            VALUES (s.role_code, s.role_name, s.department, s.default_hourly_rate)
        OUTPUT N'dw.dim_role', $action INTO @changes (table_name, merge_action);

        -- Dimension rows are never deleted: facts of earlier dates still point at them.

        INSERT INTO @summary (table_name, staged_rows, inserted, updated, deleted)
        SELECT k.table_name,
               k.staged_rows,
               COUNT(CASE WHEN c.merge_action = N'INSERT' THEN 1 END),
               COUNT(CASE WHEN c.merge_action = N'UPDATE' THEN 1 END),
               COUNT(CASE WHEN c.merge_action = N'DELETE' THEN 1 END)
        FROM (VALUES (N'dw.dim_date', @staged_date),
                     (N'dw.dim_site', @staged_site),
                     (N'dw.dim_role', @staged_role)) AS k (table_name, staged_rows)
        LEFT JOIN @changes AS c ON c.table_name = k.table_name
        GROUP BY k.table_name, k.staged_rows;

        INSERT INTO dw.load_log (procedure_name, business_date, table_name, staged_rows, inserted, updated, deleted)
        SELECT N'dw.usp_merge_dimensions', NULL, table_name, staged_rows, inserted, updated, deleted
        FROM @summary;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT table_name, inserted, updated, deleted, staged_rows
    FROM @summary
    ORDER BY table_name;
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_merge_daily_facts
    @business_date DATE
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @message NVARCHAR(400);
    DECLARE @date_key INT = (SELECT date_key FROM dw.dim_date WHERE calendar_date = @business_date);

    IF @date_key IS NULL
    BEGIN
        SET @message = CONCAT(N'business date ', CONVERT(CHAR(10), @business_date, 23),
                              N' is not in dw.dim_date');
        THROW 50001, @message, 1;
    END;

    -- Staging must hold exactly one business date: the one being merged. Anything else
    -- would make the NOT MATCHED BY SOURCE branch delete the wrong rows.
    IF EXISTS (SELECT 1 FROM stg.fact_daily_site_kpis
               WHERE business_date IS NULL OR business_date <> @business_date)
       OR EXISTS (SELECT 1 FROM stg.fact_labour_by_role
                  WHERE business_date IS NULL OR business_date <> @business_date)
    BEGIN
        SET @message = CONCAT(N'staging holds rows for a date other than ',
                              CONVERT(CHAR(10), @business_date, 23));
        THROW 50002, @message, 1;
    END;

    IF EXISTS (SELECT 1 FROM stg.fact_daily_site_kpis AS s
               WHERE NOT EXISTS (SELECT 1 FROM dw.dim_site AS d WHERE d.site_id = s.site_id))
       OR EXISTS (SELECT 1 FROM stg.fact_labour_by_role AS s
                  WHERE NOT EXISTS (SELECT 1 FROM dw.dim_site AS d WHERE d.site_id = s.site_id))
       OR EXISTS (SELECT 1 FROM stg.fact_labour_by_role AS s
                  WHERE NOT EXISTS (SELECT 1 FROM dw.dim_role AS r WHERE r.role_code = s.role_code))
    BEGIN
        THROW 50003, N'staging references a site or role that is not in the dimensions; load dimensions first', 1;
    END;

    DECLARE @changes TABLE (table_name SYSNAME NOT NULL, merge_action NVARCHAR(10) NOT NULL);
    DECLARE @summary TABLE (
        table_name  SYSNAME NOT NULL,
        staged_rows INT     NOT NULL,
        inserted    INT     NOT NULL,
        updated     INT     NOT NULL,
        deleted     INT     NOT NULL
    );
    DECLARE @staged_daily INT = (SELECT COUNT(*) FROM stg.fact_daily_site_kpis);
    DECLARE @staged_role INT = (SELECT COUNT(*) FROM stg.fact_labour_by_role);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- The target is limited to this date, so NOT MATCHED BY SOURCE only removes
        -- rows of this date that gold no longer has. Other dates are never touched.
        WITH day_rows AS (
            SELECT *
            FROM dw.fact_daily_site_kpis
            WHERE date_key = @date_key
        )
        MERGE day_rows AS t
        USING (
            SELECT @date_key AS date_key,
                   d.site_key,
                   s.order_count, s.covers, s.gross_sales, s.discount_amount, s.refund_amount,
                   s.net_sales, s.void_count, s.void_amount, s.shift_count, s.labour_hours,
                   s.labour_cost, s.labour_cost_pct, s.sales_per_labour_hour
            FROM stg.fact_daily_site_kpis AS s
            JOIN dw.dim_site AS d ON d.site_id = s.site_id
        ) AS src
            ON t.date_key = src.date_key AND t.site_key = src.site_key
        WHEN MATCHED AND EXISTS (
            SELECT src.order_count, src.covers, src.gross_sales, src.discount_amount, src.refund_amount,
                   src.net_sales, src.void_count, src.void_amount, src.shift_count, src.labour_hours,
                   src.labour_cost, src.labour_cost_pct, src.sales_per_labour_hour
            EXCEPT
            SELECT t.order_count, t.covers, t.gross_sales, t.discount_amount, t.refund_amount,
                   t.net_sales, t.void_count, t.void_amount, t.shift_count, t.labour_hours,
                   t.labour_cost, t.labour_cost_pct, t.sales_per_labour_hour
        ) THEN
            UPDATE SET
                order_count = src.order_count,
                covers = src.covers,
                gross_sales = src.gross_sales,
                discount_amount = src.discount_amount,
                refund_amount = src.refund_amount,
                net_sales = src.net_sales,
                void_count = src.void_count,
                void_amount = src.void_amount,
                shift_count = src.shift_count,
                labour_hours = src.labour_hours,
                labour_cost = src.labour_cost,
                labour_cost_pct = src.labour_cost_pct,
                sales_per_labour_hour = src.sales_per_labour_hour,
                loaded_at = SYSUTCDATETIME()
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (date_key, site_key, order_count, covers, gross_sales, discount_amount, refund_amount,
                    net_sales, void_count, void_amount, shift_count, labour_hours, labour_cost,
                    labour_cost_pct, sales_per_labour_hour)
            VALUES (src.date_key, src.site_key, src.order_count, src.covers, src.gross_sales,
                    src.discount_amount, src.refund_amount, src.net_sales, src.void_count,
                    src.void_amount, src.shift_count, src.labour_hours, src.labour_cost,
                    src.labour_cost_pct, src.sales_per_labour_hour)
        WHEN NOT MATCHED BY SOURCE THEN
            DELETE
        OUTPUT N'dw.fact_daily_site_kpis', $action INTO @changes (table_name, merge_action);

        WITH day_rows AS (
            SELECT *
            FROM dw.fact_labour_by_role
            WHERE date_key = @date_key
        )
        MERGE day_rows AS t
        USING (
            SELECT @date_key AS date_key,
                   d.site_key,
                   r.role_key,
                   s.shift_count, s.employee_count, s.labour_hours, s.labour_cost, s.avg_hourly_rate
            FROM stg.fact_labour_by_role AS s
            JOIN dw.dim_site AS d ON d.site_id = s.site_id
            JOIN dw.dim_role AS r ON r.role_code = s.role_code
        ) AS src
            ON t.date_key = src.date_key AND t.site_key = src.site_key AND t.role_key = src.role_key
        WHEN MATCHED AND EXISTS (
            SELECT src.shift_count, src.employee_count, src.labour_hours, src.labour_cost, src.avg_hourly_rate
            EXCEPT
            SELECT t.shift_count, t.employee_count, t.labour_hours, t.labour_cost, t.avg_hourly_rate
        ) THEN
            UPDATE SET
                shift_count = src.shift_count,
                employee_count = src.employee_count,
                labour_hours = src.labour_hours,
                labour_cost = src.labour_cost,
                avg_hourly_rate = src.avg_hourly_rate,
                loaded_at = SYSUTCDATETIME()
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (date_key, site_key, role_key, shift_count, employee_count, labour_hours, labour_cost,
                    avg_hourly_rate)
            VALUES (src.date_key, src.site_key, src.role_key, src.shift_count, src.employee_count,
                    src.labour_hours, src.labour_cost, src.avg_hourly_rate)
        WHEN NOT MATCHED BY SOURCE THEN
            DELETE
        OUTPUT N'dw.fact_labour_by_role', $action INTO @changes (table_name, merge_action);

        INSERT INTO @summary (table_name, staged_rows, inserted, updated, deleted)
        SELECT k.table_name,
               k.staged_rows,
               COUNT(CASE WHEN c.merge_action = N'INSERT' THEN 1 END),
               COUNT(CASE WHEN c.merge_action = N'UPDATE' THEN 1 END),
               COUNT(CASE WHEN c.merge_action = N'DELETE' THEN 1 END)
        FROM (VALUES (N'dw.fact_daily_site_kpis', @staged_daily),
                     (N'dw.fact_labour_by_role', @staged_role)) AS k (table_name, staged_rows)
        LEFT JOIN @changes AS c ON c.table_name = k.table_name
        GROUP BY k.table_name, k.staged_rows;

        INSERT INTO dw.load_log (procedure_name, business_date, table_name, staged_rows, inserted, updated, deleted)
        SELECT N'dw.usp_merge_daily_facts', @business_date, table_name, staged_rows, inserted, updated, deleted
        FROM @summary;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT table_name, inserted, updated, deleted, staged_rows
    FROM @summary
    ORDER BY table_name;
END;
GO
