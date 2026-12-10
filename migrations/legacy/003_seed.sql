USE legacy;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.Customers)
BEGIN
    INSERT INTO dbo.Customers (Name, Email, Phone, CreditLimit, Status) VALUES
        (N'Acme Industrial', N'ops@acme.example', N'+1-555-0100', 25000.00, N'active'),
        (N'Northwind Traders', N'hello@northwind.example', N'+1-555-0111', 12000.00, N'active'),
        (N'Globex Corporation', N'finance@globex.example', NULL, 5000.00, N'hold');

    INSERT INTO dbo.sync_identity (legacy_table, legacy_pk, entity_id)
    SELECT N'Customers', CAST(CustomerID AS nvarchar(128)), global_id FROM dbo.Customers;
END
GO

IF NOT EXISTS (SELECT 1 FROM dbo.Orders)
BEGIN
    DECLARE @c1 int;
    DECLARE @c2 int;
    SELECT @c1 = MIN(CustomerID), @c2 = MAX(CustomerID) FROM dbo.Customers;

    IF @c1 IS NOT NULL
    BEGIN
        INSERT INTO dbo.Orders (CustomerID, OrderNo, Total, Status) VALUES (@c1, N'SO-1001', 1849.50, N'shipped');
        IF @c2 IS NOT NULL AND @c2 <> @c1
            INSERT INTO dbo.Orders (CustomerID, OrderNo, Total, Status) VALUES (@c2, N'SO-1002', 320.00, N'new');

        INSERT INTO dbo.sync_identity (legacy_table, legacy_pk, entity_id)
        SELECT N'Orders', CAST(OrderID AS nvarchar(128)), global_id FROM dbo.Orders;
    END
END
GO

IF NOT EXISTS (SELECT 1 FROM dbo.OrderLines)
BEGIN
    DECLARE @o1 int;
    DECLARE @o2 int;
    SELECT @o1 = MIN(OrderID), @o2 = MAX(OrderID) FROM dbo.Orders;

    IF @o1 IS NOT NULL
    BEGIN
        INSERT INTO dbo.OrderLines (OrderID, ProductCode, Quantity, UnitPrice) VALUES
            (@o1, N'SKU-100', 3, 499.50),
            (@o1, N'SKU-200', 1, 350.00);

        IF @o2 IS NOT NULL AND @o2 <> @o1
            INSERT INTO dbo.OrderLines (OrderID, ProductCode, Quantity, UnitPrice) VALUES (@o2, N'SKU-100', 2, 160.00);

        INSERT INTO dbo.sync_identity (legacy_table, legacy_pk, entity_id)
        SELECT N'OrderLines', CAST(OrderLineID AS nvarchar(128)), global_id FROM dbo.OrderLines;
    END
END
GO

IF NOT EXISTS (SELECT 1 FROM dbo.schema_migrations WHERE version = N'003_seed.sql')
    INSERT INTO dbo.schema_migrations (version) VALUES (N'003_seed.sql');
GO
