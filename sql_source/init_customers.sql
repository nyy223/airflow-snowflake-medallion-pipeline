-- Source 3: customers_db
-- Run once after the container is up to create the schema.
-- sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' -i init_customers.sql

IF DB_ID('CustomersDB') IS NULL
BEGIN
    CREATE DATABASE CustomersDB;
END
GO

USE CustomersDB;
GO

IF OBJECT_ID('dbo.Customers', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Customers (
        customer_id     VARCHAR(20)  PRIMARY KEY,
        full_name       VARCHAR(100) NOT NULL,
        email           VARCHAR(150) NOT NULL,
        city            VARCHAR(50),
        signup_date     DATETIME2    NOT NULL,
        updated_at      DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

-- seed ~500 customers so there's historical data to backfill
IF NOT EXISTS (SELECT 1 FROM dbo.Customers)
BEGIN
    DECLARE @i INT = 0;
    WHILE @i < 500
    BEGIN
        INSERT INTO dbo.Customers (customer_id, full_name, email, city, signup_date, updated_at)
        VALUES (
            CONCAT('C', 1000 + @i),
            CONCAT('Customer ', 1000 + @i),
            CONCAT('customer', 1000 + @i, '@example.com'),
            (SELECT TOP 1 city FROM (VALUES ('Surabaya'),('Jakarta'),('Bandung'),('Medan'),('Makassar')) AS c(city) ORDER BY NEWID()),
            DATEADD(DAY, -CAST(RAND()*365 AS INT), SYSUTCDATETIME()),
            SYSUTCDATETIME()
        );
        SET @i += 1;
    END
END
GO
