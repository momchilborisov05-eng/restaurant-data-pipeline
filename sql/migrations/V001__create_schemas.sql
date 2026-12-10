-- stg: one load's worth of rows, written by Spark over JDBC and keyed by natural keys.
-- dw:  the star schema that reports and views read from.
CREATE SCHEMA stg AUTHORIZATION dbo;
GO

CREATE SCHEMA dw AUTHORIZATION dbo;
GO
