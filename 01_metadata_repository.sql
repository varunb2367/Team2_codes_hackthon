/*
Metadata-Driven Ingestion & Data Quality Platform
SQL Server central repository - starter implementation

Security note: use managed identity/service principals and Key Vault-backed linked services.
Do not store passwords, tokens, or connection strings in this repository.
*/

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'meta') EXEC(N'CREATE SCHEMA meta');
GO

CREATE TABLE meta.PipelineConfig
(
    ConfigId                 BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_PipelineConfig PRIMARY KEY,
    PipelineKey              NVARCHAR(150) NOT NULL,
    TenantKey                NVARCHAR(100) NOT NULL,
    Environment              NVARCHAR(20)  NOT NULL,
    ConfigVersion            INT NOT NULL,
    ConfigStatus             VARCHAR(20) NOT NULL CONSTRAINT DF_PipelineConfig_Status DEFAULT ('DRAFT'),
    IsEnabled                BIT NOT NULL CONSTRAINT DF_PipelineConfig_Enabled DEFAULT (0),
    SourceConnector          VARCHAR(50) NOT NULL,
    SourceLinkedService      NVARCHAR(150) NOT NULL,
    SourceSchema             NVARCHAR(128) NULL,
    SourceObject             NVARCHAR(256) NULL,
    SourceQuery              NVARCHAR(MAX) NULL,
    DestinationConnector     VARCHAR(50) NOT NULL,
    DestinationLinkedService NVARCHAR(150) NOT NULL,
    DestinationSchema       NVARCHAR(128) NOT NULL,
    DestinationObject       NVARCHAR(256) NOT NULL,
    LoadType                 VARCHAR(20) NOT NULL,
    WatermarkColumn          NVARCHAR(128) NULL,
    FreshnessSlaMinutes      INT NOT NULL,
    SchemaPolicy             VARCHAR(30) NOT NULL CONSTRAINT DF_PipelineConfig_SchemaPolicy DEFAULT ('STRICT'),
    ConfigJson               NVARCHAR(MAX) NOT NULL,
    CreatedBy                NVARCHAR(128) NOT NULL,
    CreatedAtUtc             DATETIME2(3) NOT NULL CONSTRAINT DF_PipelineConfig_Created DEFAULT (SYSUTCDATETIME()),
    ApprovedBy               NVARCHAR(128) NULL,
    ApprovedAtUtc            DATETIME2(3) NULL,
    CONSTRAINT UQ_PipelineConfig_Version UNIQUE (PipelineKey, TenantKey, Environment, ConfigVersion),
    CONSTRAINT CK_PipelineConfig_Status CHECK (ConfigStatus IN ('DRAFT','APPROVED','REJECTED','RETIRED')),
    CONSTRAINT CK_PipelineConfig_LoadType CHECK (LoadType IN ('FULL','INCREMENTAL')),
    CONSTRAINT CK_PipelineConfig_SchemaPolicy CHECK (SchemaPolicy IN ('STRICT','ADD_NULLABLE','PAUSE')),
    CONSTRAINT CK_PipelineConfig_SLA CHECK (FreshnessSlaMinutes > 0),
    CONSTRAINT CK_PipelineConfig_Json CHECK (ISJSON(ConfigJson) = 1)
);
GO

CREATE INDEX IX_PipelineConfig_Runnable
ON meta.PipelineConfig(Environment, IsEnabled, ConfigStatus, TenantKey, PipelineKey, ConfigVersion DESC);
GO

CREATE TABLE meta.DQRule
(
    DQRuleId          BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DQRule PRIMARY KEY,
    ConfigId          BIGINT NOT NULL,
    RuleKey           NVARCHAR(150) NOT NULL,
    RuleType          VARCHAR(30) NOT NULL,
    ColumnName        NVARCHAR(128) NULL,
    ThresholdValue    DECIMAL(19,4) NULL,
    Severity          VARCHAR(10) NOT NULL CONSTRAINT DF_DQRule_Severity DEFAULT ('ERROR'),
    IsEnabled         BIT NOT NULL CONSTRAINT DF_DQRule_Enabled DEFAULT (1),
    CreatedAtUtc      DATETIME2(3) NOT NULL CONSTRAINT DF_DQRule_Created DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT FK_DQRule_Config FOREIGN KEY (ConfigId) REFERENCES meta.PipelineConfig(ConfigId),
    CONSTRAINT UQ_DQRule_Config_Rule UNIQUE (ConfigId, RuleKey),
    CONSTRAINT CK_DQRule_Type CHECK (RuleType IN ('NOT_NULL','UNIQUE','ROW_COUNT_MIN','ROW_COUNT_MAX')),
    CONSTRAINT CK_DQRule_Severity CHECK (Severity IN ('WARN','ERROR'))
);
GO

CREATE TABLE meta.PipelineWatermark
(
    ConfigId          BIGINT NOT NULL CONSTRAINT PK_PipelineWatermark PRIMARY KEY,
    WatermarkValue    NVARCHAR(4000) NULL,
    UpdatedAtUtc      DATETIME2(3) NOT NULL CONSTRAINT DF_Watermark_Updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT FK_Watermark_Config FOREIGN KEY (ConfigId) REFERENCES meta.PipelineConfig(ConfigId)
);
GO

CREATE TABLE meta.PipelineRun
(
    RunId             UNIQUEIDENTIFIER NOT NULL CONSTRAINT PK_PipelineRun PRIMARY KEY,
    ConfigId          BIGINT NOT NULL,
    PipelineKey       NVARCHAR(150) NOT NULL,
    TenantKey         NVARCHAR(100) NOT NULL,
    Environment       NVARCHAR(20) NOT NULL,
    ConfigVersion     INT NOT NULL,
    ADFRunId          NVARCHAR(100) NULL,
    RunStatus         VARCHAR(20) NOT NULL,
    StartedAtUtc      DATETIME2(3) NOT NULL,
    CompletedAtUtc    DATETIME2(3) NULL,
    RowsRead          BIGINT NULL,
    RowsWritten       BIGINT NULL,
    ErrorCode         NVARCHAR(100) NULL,
    ErrorMessage      NVARCHAR(4000) NULL,
    CONSTRAINT FK_PipelineRun_Config FOREIGN KEY (ConfigId) REFERENCES meta.PipelineConfig(ConfigId),
    CONSTRAINT CK_PipelineRun_Status CHECK (RunStatus IN ('RUNNING','SUCCEEDED','FAILED','DQ_FAILED','CANCELLED'))
);
GO

CREATE INDEX IX_PipelineRun_Recent ON meta.PipelineRun(PipelineKey, TenantKey, StartedAtUtc DESC);
GO

CREATE TABLE meta.DQResult
(
    DQResultId        BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_DQResult PRIMARY KEY,
    RunId             UNIQUEIDENTIFIER NOT NULL,
    DQRuleId          BIGINT NOT NULL,
    RuleKey           NVARCHAR(150) NOT NULL,
    RuleStatus        VARCHAR(10) NOT NULL,
    ObservedValue     DECIMAL(19,4) NULL,
    ThresholdValue    DECIMAL(19,4) NULL,
    Details           NVARCHAR(1000) NULL,
    EvaluatedAtUtc    DATETIME2(3) NOT NULL CONSTRAINT DF_DQResult_Evaluated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT FK_DQResult_Run FOREIGN KEY (RunId) REFERENCES meta.PipelineRun(RunId),
    CONSTRAINT FK_DQResult_Rule FOREIGN KEY (DQRuleId) REFERENCES meta.DQRule(DQRuleId),
    CONSTRAINT CK_DQResult_Status CHECK (RuleStatus IN ('PASS','FAIL','WARN'))
);
GO

CREATE TABLE meta.PipelineEvent
(
    EventId           BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_PipelineEvent PRIMARY KEY,
    RunId             UNIQUEIDENTIFIER NULL,
    PipelineKey       NVARCHAR(150) NOT NULL,
    TenantKey         NVARCHAR(100) NOT NULL,
    EventType         NVARCHAR(100) NOT NULL,
    EventTimeUtc      DATETIME2(3) NOT NULL CONSTRAINT DF_PipelineEvent_Time DEFAULT (SYSUTCDATETIME()),
    EventPayload      NVARCHAR(MAX) NULL,
    CONSTRAINT FK_PipelineEvent_Run FOREIGN KEY (RunId) REFERENCES meta.PipelineRun(RunId),
    CONSTRAINT CK_PipelineEvent_Json CHECK (EventPayload IS NULL OR ISJSON(EventPayload) = 1)
);
GO

CREATE VIEW meta.vw_RunnablePipelineConfig
AS
SELECT ConfigId, PipelineKey, TenantKey, Environment, ConfigVersion,
       SourceConnector, SourceLinkedService, SourceSchema, SourceObject, SourceQuery,
       DestinationConnector, DestinationLinkedService, DestinationSchema, DestinationObject,
       LoadType, WatermarkColumn, FreshnessSlaMinutes, SchemaPolicy, ConfigJson
FROM meta.PipelineConfig
WHERE IsEnabled = 1 AND ConfigStatus = 'APPROVED';
GO

/* Returns one row per approved, enabled pipeline. Filter by ADF environment parameter. */
CREATE OR ALTER PROCEDURE meta.usp_GetRunnablePipelines
    @Environment NVARCHAR(20)
AS
BEGIN
    SET NOCOUNT ON;
    SELECT ConfigId, PipelineKey, TenantKey, Environment, ConfigVersion,
           SourceConnector, SourceLinkedService, SourceSchema, SourceObject, SourceQuery,
           DestinationConnector, DestinationLinkedService, DestinationSchema, DestinationObject,
           LoadType, WatermarkColumn, FreshnessSlaMinutes, SchemaPolicy, ConfigJson
    FROM meta.vw_RunnablePipelineConfig
    WHERE Environment = @Environment
    ORDER BY TenantKey, PipelineKey;
END;
GO

/* Validate before approval/deployment and again at runtime. */
CREATE OR ALTER PROCEDURE meta.usp_ValidatePipelineConfig
    @ConfigId BIGINT
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Errors TABLE (ValidationError NVARCHAR(1000));
    DECLARE @Json NVARCHAR(MAX), @SourceConnector VARCHAR(50), @DestinationConnector VARCHAR(50),
            @LoadType VARCHAR(20), @Sla INT, @Status VARCHAR(20);

    SELECT @Json = ConfigJson, @SourceConnector = SourceConnector,
           @DestinationConnector = DestinationConnector, @LoadType = LoadType,
           @Sla = FreshnessSlaMinutes, @Status = ConfigStatus
    FROM meta.PipelineConfig WHERE ConfigId = @ConfigId;

    IF @Json IS NULL INSERT @Errors VALUES ('ConfigId does not exist.');
    IF @Json IS NOT NULL AND ISJSON(@Json) <> 1 INSERT @Errors VALUES ('ConfigJson is not valid JSON.');
    IF @SourceConnector NOT IN ('SQLSERVER') INSERT @Errors VALUES ('Source connector has no registered adapter in this starter implementation.');
    IF @DestinationConnector NOT IN ('SQLSERVER') INSERT @Errors VALUES ('Destination connector has no registered adapter in this starter implementation.');
    IF @LoadType NOT IN ('FULL','INCREMENTAL') INSERT @Errors VALUES ('LoadType must be FULL or INCREMENTAL.');
    IF @Sla IS NULL OR @Sla <= 0 INSERT @Errors VALUES ('FreshnessSlaMinutes must be greater than zero.');
    IF @Json IS NOT NULL AND JSON_VALUE(@Json, '$.source.query') IS NULL
       AND (JSON_VALUE(@Json, '$.source.schema') IS NULL OR JSON_VALUE(@Json, '$.source.object') IS NULL)
       INSERT @Errors VALUES ('Provide source.query or both source.schema and source.object.');
    IF @Json IS NOT NULL AND (JSON_VALUE(@Json, '$.destination.schema') IS NULL OR JSON_VALUE(@Json, '$.destination.object') IS NULL)
       INSERT @Errors VALUES ('Destination schema and object are required in ConfigJson.');

    SELECT ValidationError FROM @Errors;
    IF EXISTS (SELECT 1 FROM @Errors) THROW 51001, 'Pipeline metadata validation failed. Review returned validation errors.', 1;
END;
GO

CREATE OR ALTER PROCEDURE meta.usp_StartPipelineRun
    @ConfigId BIGINT,
    @ADFRunId NVARCHAR(100),
    @RunId UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @PipelineKey NVARCHAR(150), @TenantKey NVARCHAR(100), @Environment NVARCHAR(20), @Version INT;
    SELECT @PipelineKey = PipelineKey, @TenantKey = TenantKey,
           @Environment = Environment, @Version = ConfigVersion
    FROM meta.PipelineConfig
    WHERE ConfigId = @ConfigId AND IsEnabled = 1 AND ConfigStatus = 'APPROVED';
    IF @PipelineKey IS NULL THROW 51002, 'Pipeline configuration is not approved/enabled or does not exist.', 1;

    IF @RunId IS NULL THROW 51009, 'RunId is required.', 1;
    INSERT meta.PipelineRun(RunId, ConfigId, PipelineKey, TenantKey, Environment,
                            ConfigVersion, ADFRunId, RunStatus, StartedAtUtc)
    VALUES(@RunId, @ConfigId, @PipelineKey, @TenantKey, @Environment,
           @Version, @ADFRunId, 'RUNNING', SYSUTCDATETIME());
    INSERT meta.PipelineEvent(RunId, PipelineKey, TenantKey, EventType, EventPayload)
    VALUES(@RunId, @PipelineKey, @TenantKey, 'INGESTION_STARTED',
           (SELECT @ADFRunId AS adfRunId, @Version AS configVersion FOR JSON PATH, WITHOUT_ARRAY_WRAPPER));
END;
GO

CREATE OR ALTER PROCEDURE meta.usp_CompletePipelineRun
    @RunId UNIQUEIDENTIFIER,
    @RunStatus VARCHAR(20),
    @RowsRead BIGINT = NULL,
    @RowsWritten BIGINT = NULL,
    @ErrorCode NVARCHAR(100) = NULL,
    @ErrorMessage NVARCHAR(4000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    IF @RunStatus NOT IN ('SUCCEEDED','FAILED','DQ_FAILED','CANCELLED')
        THROW 51003, 'Invalid terminal run status.', 1;

    UPDATE meta.PipelineRun
       SET RunStatus = @RunStatus, CompletedAtUtc = SYSUTCDATETIME(),
           RowsRead = @RowsRead, RowsWritten = @RowsWritten,
           ErrorCode = @ErrorCode, ErrorMessage = @ErrorMessage
     WHERE RunId = @RunId AND RunStatus = 'RUNNING';

    IF @@ROWCOUNT = 0 THROW 51004, 'RunId not found or run is already completed.', 1;

    INSERT meta.PipelineEvent(RunId, PipelineKey, TenantKey, EventType, EventPayload)
    SELECT RunId, PipelineKey, TenantKey, 'INGESTION_' + @RunStatus,
           (SELECT @RowsRead AS rowsRead, @RowsWritten AS rowsWritten,
                   @ErrorCode AS errorCode, @ErrorMessage AS errorMessage
            FOR JSON PATH, WITHOUT_ARRAY_WRAPPER)
    FROM meta.PipelineRun WHERE RunId = @RunId;
END;
GO

/* Executes safe, parameterized-by-metadata DQ templates against the configured destination table.
   Dynamic identifiers are always quoted with QUOTENAME; arbitrary SQL is never stored in metadata. */
CREATE OR ALTER PROCEDURE meta.usp_RunDQRules
    @RunId UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @ConfigId BIGINT, @SchemaName SYSNAME, @TableName SYSNAME,
            @RuleId BIGINT, @RuleKey NVARCHAR(150), @RuleType VARCHAR(30),
            @ColumnName SYSNAME, @Threshold DECIMAL(19,4), @Severity VARCHAR(10),
            @Sql NVARCHAR(MAX), @Observed DECIMAL(19,4), @Status VARCHAR(10), @Details NVARCHAR(1000);

    SELECT @ConfigId = r.ConfigId, @SchemaName = c.DestinationSchema, @TableName = c.DestinationObject
    FROM meta.PipelineRun r JOIN meta.PipelineConfig c ON c.ConfigId = r.ConfigId
    WHERE r.RunId = @RunId;
    IF @ConfigId IS NULL THROW 51005, 'Unknown RunId.', 1;

    DECLARE dq CURSOR LOCAL FAST_FORWARD FOR
        SELECT DQRuleId, RuleKey, RuleType, ColumnName, ThresholdValue, Severity
        FROM meta.DQRule WHERE ConfigId = @ConfigId AND IsEnabled = 1 ORDER BY DQRuleId;
    OPEN dq;
    FETCH NEXT FROM dq INTO @RuleId, @RuleKey, @RuleType, @ColumnName, @Threshold, @Severity;
    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @Observed = NULL; SET @Status = 'PASS'; SET @Details = NULL;
        IF OBJECT_ID(QUOTENAME(@SchemaName) + '.' + QUOTENAME(@TableName), 'U') IS NULL
            THROW 51006, 'Configured destination table does not exist for DQ evaluation.', 1;

        IF @RuleType IN ('NOT_NULL','UNIQUE') AND
           NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(QUOTENAME(@SchemaName)+'.'+QUOTENAME(@TableName)) AND name = @ColumnName)
            THROW 51007, 'DQ rule references a column that does not exist.', 1;

        IF @RuleType = 'NOT_NULL'
        BEGIN
            SET @Sql = N'SELECT @v = COUNT_BIG(*) FROM ' + QUOTENAME(@SchemaName) + N'.' + QUOTENAME(@TableName) +
                       N' WHERE ' + QUOTENAME(@ColumnName) + N' IS NULL;';
            EXEC sys.sp_executesql @Sql, N'@v DECIMAL(19,4) OUTPUT', @v = @Observed OUTPUT;
            IF @Observed > 0 SET @Status = 'FAIL';
            SET @Details = N'Null row count';
        END
        ELSE IF @RuleType = 'UNIQUE'
        BEGIN
            SET @Sql = N'SELECT @v = COUNT_BIG(*) FROM (SELECT ' + QUOTENAME(@ColumnName) + N' FROM ' +
                       QUOTENAME(@SchemaName) + N'.' + QUOTENAME(@TableName) + N' GROUP BY ' +
                       QUOTENAME(@ColumnName) + N' HAVING COUNT_BIG(*) > 1) d;';
            EXEC sys.sp_executesql @Sql, N'@v DECIMAL(19,4) OUTPUT', @v = @Observed OUTPUT;
            IF @Observed > 0 SET @Status = 'FAIL';
            SET @Details = N'Duplicate value groups';
        END
        ELSE IF @RuleType = 'ROW_COUNT_MIN'
        BEGIN
            SET @Sql = N'SELECT @v = COUNT_BIG(*) FROM ' + QUOTENAME(@SchemaName) + N'.' + QUOTENAME(@TableName) + N';';
            EXEC sys.sp_executesql @Sql, N'@v DECIMAL(19,4) OUTPUT', @v = @Observed OUTPUT;
            IF @Observed < @Threshold SET @Status = 'FAIL';
            SET @Details = N'Actual row count compared with minimum';
        END
        ELSE IF @RuleType = 'ROW_COUNT_MAX'
        BEGIN
            SET @Sql = N'SELECT @v = COUNT_BIG(*) FROM ' + QUOTENAME(@SchemaName) + N'.' + QUOTENAME(@TableName) + N';';
            EXEC sys.sp_executesql @Sql, N'@v DECIMAL(19,4) OUTPUT', @v = @Observed OUTPUT;
            IF @Observed > @Threshold SET @Status = 'FAIL';
            SET @Details = N'Actual row count compared with maximum';
        END;

        INSERT meta.DQResult(RunId, DQRuleId, RuleKey, RuleStatus, ObservedValue, ThresholdValue, Details)
        VALUES(@RunId, @RuleId, @RuleKey,
               CASE WHEN @Status = 'FAIL' AND @Severity = 'WARN' THEN 'WARN' ELSE @Status END,
               @Observed, @Threshold, @Details);

        FETCH NEXT FROM dq INTO @RuleId, @RuleKey, @RuleType, @ColumnName, @Threshold, @Severity;
    END;
    CLOSE dq; DEALLOCATE dq;

    IF EXISTS (SELECT 1 FROM meta.DQResult WHERE RunId = @RunId AND RuleStatus = 'FAIL')
        THROW 51008, 'One or more data quality rules failed.', 1;
END;
GO

/* Example metadata. Replace linked-service names and objects with real ADF resources. */
DECLARE @ConfigJson NVARCHAR(MAX) = N'{
  "source": {"connector":"SQLSERVER", "linkedService":"LS_SQLSERVER_SOURCE", "schema":"dbo", "object":"HR_Employee", "query":null},
  "destination": {"connector":"SQLSERVER", "linkedService":"LS_SQLSERVER_TARGET", "schema":"landing", "object":"HR_Employee"},
  "load": {"type":"FULL", "watermarkColumn":null},
  "schemaPolicy":"STRICT",
  "freshnessSlaMinutes":15
}';

IF NOT EXISTS (SELECT 1 FROM meta.PipelineConfig WHERE PipelineKey='HR_EMPLOYEE' AND TenantKey='TENANT_A' AND Environment='DEV' AND ConfigVersion=1)
BEGIN
    INSERT meta.PipelineConfig
    (PipelineKey,TenantKey,Environment,ConfigVersion,ConfigStatus,IsEnabled,
     SourceConnector,SourceLinkedService,SourceSchema,SourceObject,SourceQuery,
     DestinationConnector,DestinationLinkedService,DestinationSchema,DestinationObject,
     LoadType,WatermarkColumn,FreshnessSlaMinutes,SchemaPolicy,ConfigJson,CreatedBy,ApprovedBy,ApprovedAtUtc)
    VALUES
    ('HR_EMPLOYEE','TENANT_A','DEV',1,'APPROVED',1,
     'SQLSERVER','LS_SQLSERVER_SOURCE','dbo','HR_Employee',NULL,
     'SQLSERVER','LS_SQLSERVER_TARGET','landing','HR_Employee',
     'FULL',NULL,15,'STRICT',@ConfigJson,SUSER_SNAME(),SUSER_SNAME(),SYSUTCDATETIME());
END;
GO

DECLARE @Cfg BIGINT = (SELECT TOP (1) ConfigId FROM meta.PipelineConfig WHERE PipelineKey='HR_EMPLOYEE' AND TenantKey='TENANT_A' AND Environment='DEV' AND ConfigVersion=1);
IF @Cfg IS NOT NULL AND NOT EXISTS (SELECT 1 FROM meta.DQRule WHERE ConfigId=@Cfg AND RuleKey='EMPLOYEE_ID_NOT_NULL')
    INSERT meta.DQRule(ConfigId,RuleKey,RuleType,ColumnName,Severity) VALUES(@Cfg,'EMPLOYEE_ID_NOT_NULL','NOT_NULL','EmployeeId','ERROR');
GO
