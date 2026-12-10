IF DB_ID('legacy') IS NULL
    CREATE DATABASE legacy;
GO

ALTER DATABASE legacy SET COMPATIBILITY_LEVEL = 110;
GO

ALTER DATABASE legacy SET RECOVERY SIMPLE;
GO

USE legacy;
GO

IF OBJECT_ID('dbo.schema_migrations', 'U') IS NULL
CREATE TABLE dbo.schema_migrations (
    version    nvarchar(200) NOT NULL CONSTRAINT pk_schema_migrations PRIMARY KEY,
    applied_at datetime2(3)  NOT NULL CONSTRAINT df_schema_migrations_applied DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('dbo.sync_identity', 'U') IS NULL
CREATE TABLE dbo.sync_identity (
    legacy_table sysname          NOT NULL,
    legacy_pk    nvarchar(128)    NOT NULL,
    entity_id    uniqueidentifier NOT NULL,
    created_at   datetime2(3)     NOT NULL CONSTRAINT df_sync_identity_created DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_sync_identity PRIMARY KEY (legacy_table, legacy_pk),
    CONSTRAINT uq_sync_identity_entity UNIQUE (entity_id)
);
GO

IF OBJECT_ID('dbo.sync_delete_journal', 'U') IS NULL
CREATE TABLE dbo.sync_delete_journal (
    journal_id   bigint            NOT NULL IDENTITY(1, 1) CONSTRAINT pk_sync_delete_journal PRIMARY KEY,
    legacy_table sysname           NOT NULL,
    legacy_pk    nvarchar(128)     NOT NULL,
    entity_id    uniqueidentifier  NULL,
    origin_node  nvarchar(64)      NULL,
    origin_seq   bigint            NULL,
    deleted_at   datetime2(3)      NOT NULL CONSTRAINT df_delete_journal_deleted DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('dbo.sync_entity_shadow', 'U') IS NULL
CREATE TABLE dbo.sync_entity_shadow (
    entity_id      uniqueidentifier NOT NULL CONSTRAINT pk_sync_entity_shadow PRIMARY KEY,
    entity_type    nvarchar(64)     NOT NULL,
    legacy_pk      nvarchar(128)    NOT NULL,
    content_hash   varbinary(32)    NOT NULL,
    version_vector nvarchar(max)    NOT NULL,
    updated_at     datetime2(3)     NOT NULL CONSTRAINT df_entity_shadow_updated DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('dbo.sync_applied_external', 'U') IS NULL
CREATE TABLE dbo.sync_applied_external (
    entity_id    uniqueidentifier NOT NULL,
    content_hash varbinary(32)    NOT NULL,
    applied_at   datetime2(3)     NOT NULL CONSTRAINT df_applied_external_applied DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_sync_applied_external PRIMARY KEY (entity_id, content_hash)
);
GO

IF OBJECT_ID('dbo.Customers', 'U') IS NULL
CREATE TABLE dbo.Customers (
    CustomerID      int              NOT NULL IDENTITY(1, 1) CONSTRAINT pk_Customers PRIMARY KEY,
    global_id       uniqueidentifier NOT NULL CONSTRAINT df_Customers_global_id DEFAULT NEWID(),
    Name            nvarchar(200)    NOT NULL,
    Email           nvarchar(200)    NULL,
    Phone           nvarchar(50)     NULL,
    CreditLimit     decimal(18, 2)   NOT NULL CONSTRAINT df_Customers_credit DEFAULT (0),
    Status          nvarchar(20)     NOT NULL CONSTRAINT df_Customers_status DEFAULT ('active'),
    UpdatedAt       datetime2(3)     NOT NULL CONSTRAINT df_Customers_updated DEFAULT SYSUTCDATETIME(),
    rv              rowversion       NOT NULL,
    sync_origin_node nvarchar(64)    NULL,
    sync_origin_seq  bigint          NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'uq_Customers_global_id')
    CREATE UNIQUE INDEX uq_Customers_global_id ON dbo.Customers (global_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_Customers_rv')
    CREATE UNIQUE INDEX ix_Customers_rv ON dbo.Customers (rv);
GO

IF OBJECT_ID('dbo.Orders', 'U') IS NULL
CREATE TABLE dbo.Orders (
    OrderID         int              NOT NULL IDENTITY(1, 1) CONSTRAINT pk_Orders PRIMARY KEY,
    global_id       uniqueidentifier NOT NULL CONSTRAINT df_Orders_global_id DEFAULT NEWID(),
    CustomerID      int              NOT NULL,
    OrderNo         nvarchar(32)     NOT NULL,
    Total           decimal(18, 2)   NOT NULL CONSTRAINT df_Orders_total DEFAULT (0),
    Status          nvarchar(20)     NOT NULL CONSTRAINT df_Orders_status DEFAULT ('new'),
    UpdatedAt       datetime2(3)     NOT NULL CONSTRAINT df_Orders_updated DEFAULT SYSUTCDATETIME(),
    rv              rowversion       NOT NULL,
    sync_origin_node nvarchar(64)    NULL,
    sync_origin_seq  bigint          NULL,
    CONSTRAINT fk_Orders_Customers FOREIGN KEY (CustomerID) REFERENCES dbo.Customers (CustomerID)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'uq_Orders_global_id')
    CREATE UNIQUE INDEX uq_Orders_global_id ON dbo.Orders (global_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'uq_Orders_OrderNo')
    CREATE UNIQUE INDEX uq_Orders_OrderNo ON dbo.Orders (OrderNo);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_Orders_rv')
    CREATE UNIQUE INDEX ix_Orders_rv ON dbo.Orders (rv);
GO

IF OBJECT_ID('dbo.OrderLines', 'U') IS NULL
CREATE TABLE dbo.OrderLines (
    OrderLineID     int              NOT NULL IDENTITY(1, 1) CONSTRAINT pk_OrderLines PRIMARY KEY,
    global_id       uniqueidentifier NOT NULL CONSTRAINT df_OrderLines_global_id DEFAULT NEWID(),
    OrderID         int              NOT NULL,
    ProductCode     nvarchar(32)     NOT NULL,
    Quantity        int              NOT NULL CONSTRAINT df_OrderLines_qty DEFAULT (1),
    UnitPrice       decimal(18, 2)   NOT NULL CONSTRAINT df_OrderLines_price DEFAULT (0),
    UpdatedAt       datetime2(3)     NOT NULL CONSTRAINT df_OrderLines_updated DEFAULT SYSUTCDATETIME(),
    rv              rowversion       NOT NULL,
    sync_origin_node nvarchar(64)    NULL,
    sync_origin_seq  bigint          NULL,
    CONSTRAINT fk_OrderLines_Orders FOREIGN KEY (OrderID) REFERENCES dbo.Orders (OrderID)
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'uq_OrderLines_global_id')
    CREATE UNIQUE INDEX uq_OrderLines_global_id ON dbo.OrderLines (global_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_OrderLines_rv')
    CREATE UNIQUE INDEX ix_OrderLines_rv ON dbo.OrderLines (rv);
GO

IF NOT EXISTS (SELECT 1 FROM dbo.schema_migrations WHERE version = N'001_schema.sql')
    INSERT INTO dbo.schema_migrations (version) VALUES (N'001_schema.sql');
GO
