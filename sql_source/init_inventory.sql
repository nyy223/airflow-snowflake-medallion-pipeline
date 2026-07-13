-- Source 4: inventory_db
-- Run once after the container is up to create the schema.
-- sqlcmd -S localhost,1434 -U sa -P 'YourStrong!Passw0rd' -i init_inventory.sql

IF DB_ID('InventoryDB') IS NULL
BEGIN
    CREATE DATABASE InventoryDB;
END
GO

USE InventoryDB;
GO

IF OBJECT_ID('dbo.Inventory', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.Inventory (
        product_id      VARCHAR(20)  PRIMARY KEY,
        product_name    VARCHAR(150) NOT NULL,
        warehouse       VARCHAR(50)  NOT NULL,
        stock_quantity  INT          NOT NULL,
        updated_at      DATETIME2    NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

-- seed 30 products matching the product_id range used by the CSV source
IF NOT EXISTS (SELECT 1 FROM dbo.Inventory)
BEGIN
    DECLARE @i INT = 0;
    WHILE @i < 30
    BEGIN
        INSERT INTO dbo.Inventory (product_id, product_name, warehouse, stock_quantity, updated_at)
        VALUES (
            CONCAT('P', 100 + @i),
            CONCAT('Product ', 100 + @i),
            (SELECT TOP 1 wh FROM (VALUES ('WH-SBY'),('WH-JKT')) AS w(wh) ORDER BY NEWID()),
            CAST(RAND()*500 AS INT),
            SYSUTCDATETIME()
        );
        SET @i += 1;
    END
END
GO
