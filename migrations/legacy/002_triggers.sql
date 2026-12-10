USE legacy;
GO

IF OBJECT_ID('dbo.trg_Customers_delete', 'TR') IS NOT NULL
    DROP TRIGGER dbo.trg_Customers_delete;
GO
CREATE TRIGGER dbo.trg_Customers_delete ON dbo.Customers AFTER DELETE AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.sync_delete_journal (legacy_table, legacy_pk, entity_id, origin_node, origin_seq)
    SELECT N'Customers', CAST(d.CustomerID AS nvarchar(128)), d.global_id, d.sync_origin_node, d.sync_origin_seq
    FROM deleted d;
END
GO

IF OBJECT_ID('dbo.trg_Orders_delete', 'TR') IS NOT NULL
    DROP TRIGGER dbo.trg_Orders_delete;
GO
CREATE TRIGGER dbo.trg_Orders_delete ON dbo.Orders AFTER DELETE AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.sync_delete_journal (legacy_table, legacy_pk, entity_id, origin_node, origin_seq)
    SELECT N'Orders', CAST(d.OrderID AS nvarchar(128)), d.global_id, d.sync_origin_node, d.sync_origin_seq
    FROM deleted d;
END
GO

IF OBJECT_ID('dbo.trg_OrderLines_delete', 'TR') IS NOT NULL
    DROP TRIGGER dbo.trg_OrderLines_delete;
GO
CREATE TRIGGER dbo.trg_OrderLines_delete ON dbo.OrderLines AFTER DELETE AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.sync_delete_journal (legacy_table, legacy_pk, entity_id, origin_node, origin_seq)
    SELECT N'OrderLines', CAST(d.OrderLineID AS nvarchar(128)), d.global_id, d.sync_origin_node, d.sync_origin_seq
    FROM deleted d;
END
GO

IF NOT EXISTS (SELECT 1 FROM dbo.schema_migrations WHERE version = N'002_triggers.sql')
    INSERT INTO dbo.schema_migrations (version) VALUES (N'002_triggers.sql');
GO
