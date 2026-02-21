-- ============================================
-- POC: CDC + Debezium - Inicialização do banco
-- ============================================

-- 1) Criar banco appdb
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'appdb')
BEGIN
    CREATE DATABASE appdb;
END
GO

USE appdb;
GO

-- 2) Habilitar CDC no banco
IF NOT EXISTS (SELECT * FROM sys.databases WHERE name = 'appdb' AND is_cdc_enabled = 1)
BEGIN
    EXEC sys.sp_cdc_enable_db;
END
GO

-- 3) Criar tabela dbo.Items
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Items' AND schema_id = SCHEMA_ID('dbo'))
BEGIN
    CREATE TABLE dbo.Items
    (
        Id        UNIQUEIDENTIFIER NOT NULL PRIMARY KEY DEFAULT NEWID(),
        Name      NVARCHAR(200)    NOT NULL,
        Status    NVARCHAR(50)     NOT NULL,
        UpdatedAt DATETIME2        NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

-- 4) Habilitar CDC na tabela Items
IF NOT EXISTS (
    SELECT * FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.Items')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name   = N'Items',
        @role_name     = NULL;
END
GO

PRINT 'CDC configurado com sucesso. Tabela cdc.dbo_Items_CT disponível.';
