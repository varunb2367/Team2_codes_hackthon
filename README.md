# Metadata-driven ingestion and data quality platform

## 1. What this implements

This starter design addresses the Problem 3 brief with:

- A central SQL Server metadata registry (`meta.PipelineConfig`) containing tenant, environment, version, connector, source, destination, load type, schema policy and freshness SLA.
- A reusable ADF orchestrator (`PL_Orchestrator`) that reads approved/enabled configurations and invokes one generic child pipeline per configuration.
- A SQL Server adapter pipeline (`PL_Generic_Ingest`) that validates metadata, copies data, executes configured DQ rules and records run outcomes.
- Centralized run, DQ and event tables for operational telemetry and downstream monitoring/trust scoring integration.
- Configuration versioning through immutable version rows. Approving a new version should not overwrite the version used by an in-flight run.

The concrete adapter in the supplied ADF JSON is **SQL Server source to SQL Server destination**. The requirement does not identify actual source technologies, so this is a working pattern/template rather than a claim that every ADF connector is already implemented.

## 2. Architecture

```text
                 SQL Server central repository
     +------------------------------------------------+
     | PipelineConfig | DQRule | PipelineWatermark     |
     | PipelineRun    | DQResult | PipelineEvent      |
     +-------------------------+----------------------+
                               ^
                               | Lookup / Stored Procedures
                               |
     +-------------------------+----------------------+
     | ADF PL_Orchestrator                            |
     |  - fetch APPROVED + enabled config per env     |
     |  - ForEach config                              |
     |  - execute PL_Generic_Ingest                   |
     +-------------------------+----------------------+
                               |
     +-------------------------v----------------------+
     | ADF PL_Generic_Ingest                          |
     | validate -> start run -> copy -> DQ -> finish  |
     +-------------------------+----------------------+
                               |
                SQL Server adapter datasets
             source table/query -> target table
```

## 3. Files

| File | Purpose |
|---|---|
| `01_metadata_repository.sql` | Creates metadata, DQ, watermark, run and event tables, views, stored procedures and one sample HR config. |
| `02_PL_Orchestrator.json` | ADF pipeline that reads runnable configurations and calls the generic pipeline. |
| `03_PL_Generic_Ingest.json` | Generic SQL Server ingestion child pipeline with DQ and run logging. |
| `04_Datasets.json` | Parameterized SQL Server datasets used by the pipelines. |

## 4. Deploy and configure

1. Create a SQL Server database for the metadata repository and execute `01_metadata_repository.sql`.
2. In ADF, create these linked services (use managed identity/Key Vault where supported):
   - `LS_MetadataRepository` -> the central SQL Server database.
   - `LS_SQLSERVER_SOURCE` -> source SQL Server.
   - `LS_SQLSERVER_TARGET` -> destination SQL Server.
3. Import/create the datasets from `04_Datasets.json` and the pipelines from the two pipeline JSON files. Resolve any factory-specific linked-service, integration-runtime and dataset references in ADF Studio.
4. Add the sample HR source and target tables, or update the sample metadata row to your real source and destination.
5. Add DQ rules in `meta.DQRule`. Approve and enable a configuration only after validation. Example:

```sql
DECLARE @ConfigId BIGINT = (
    SELECT ConfigId
    FROM meta.PipelineConfig
    WHERE PipelineKey = 'HR_EMPLOYEE'
      AND TenantKey = 'TENANT_A'
      AND Environment = 'DEV'
      AND ConfigVersion = 1
);

EXEC meta.usp_ValidatePipelineConfig @ConfigId;

SELECT * FROM meta.PipelineConfig WHERE ConfigId = @ConfigId;
SELECT * FROM meta.DQRule WHERE ConfigId = @ConfigId;
```

6. Run `PL_Orchestrator` with `Environment = DEV`. The orchestrator runs approved/enabled rows only.
7. Monitor:

```sql
SELECT TOP (100) * FROM meta.PipelineRun ORDER BY StartedAtUtc DESC;
SELECT TOP (200) * FROM meta.DQResult ORDER BY EvaluatedAtUtc DESC;
SELECT TOP (200) * FROM meta.PipelineEvent ORDER BY EventTimeUtc DESC;
```

## 5. Metadata example

`ConfigJson` is the extensible connector-specific configuration payload. The relational columns provide common fields for filtering, governance and reporting.

```json
{
  "source": {
    "connector": "SQLSERVER",
    "linkedService": "LS_SQLSERVER_SOURCE",
    "schema": "dbo",
    "object": "HR_Employee",
    "query": null
  },
  "destination": {
    "connector": "SQLSERVER",
    "linkedService": "LS_SQLSERVER_TARGET",
    "schema": "landing",
    "object": "HR_Employee"
  },
  "load": { "type": "FULL", "watermarkColumn": null },
  "schemaPolicy": "STRICT",
  "freshnessSlaMinutes": 15
}
```

Avoid secrets in `ConfigJson`. Store credentials in Key Vault/managed-identity linked services. Treat metadata as code: create a DRAFT version, validate it, approve it, then enable it. Do not edit a configuration version after it has been used in production; publish a new version instead.

## 6. DQ rules currently supported

| RuleType | Meaning | Metadata fields |
|---|---|---|
| `NOT_NULL` | Fails if any row has NULL in the specified column | `ColumnName` |
| `UNIQUE` | Fails if duplicate groups exist for the specified column | `ColumnName` |
| `ROW_COUNT_MIN` | Fails if destination row count is below threshold | `ThresholdValue` |
| `ROW_COUNT_MAX` | Fails if destination row count is above threshold | `ThresholdValue` |

The stored procedure uses fixed rule templates and `QUOTENAME` for identifiers. It deliberately does **not** execute arbitrary SQL supplied in metadata.

## 7. Decisions for the guiding questions

### Add source types and DQ rules later

Keep common pipeline fields relational and put connector-specific options under `ConfigJson`. Implement one adapter branch/child pipeline and its datasets per connector family (SQL Server, REST, SFTP/CSV, etc.). Keep DQ rules as a rule catalogue with typed parameters, not free-form SQL. Add a new rule type by adding a validated template to `usp_RunDQRules` or by dispatching to a dedicated DQ child pipeline.

ADF cannot instantiate an arbitrary connector merely because a connector name is present in a table. Each connector still needs an ADF linked service, dataset and adapter implementation. The orchestrator and registry remain unchanged when an already-supported adapter is configured.

### Prevent bad metadata from breaking pipelines/tenants

- Use separate config versions per tenant/environment; never update a version in place after approval.
- Validate JSON, connector allowlists, required fields, schema/object identifiers, SLA ranges and DQ rule references before approval and again at runtime.
- Use a DRAFT -> APPROVED -> RETIRED lifecycle; only APPROVED + enabled rows are runnable.
- Apply least-privilege SQL permissions. Pipeline identities should read approved metadata and write run telemetry, not approve production metadata.
- Use a canary tenant/config first, then promote the same versioned payload through environments.
- Limit ForEach concurrency (`batchCount`) and use tenant-level concurrency controls if one tenant must not starve another.

### Schema change policy

Recommended default is `STRICT`: compare source schema with the registered schema contract before copy and pause on breaking changes. For `ADD_NULLABLE`, permit only additive nullable columns after recording a schema-change event and updating the approved contract. For `PAUSE`, stop on any drift and require an owner to review/approve a new version. Never silently drop, rename or change the type of a column.

The supplied starter stores `SchemaPolicy` but does not yet implement source-schema comparison or automatic schema evolution. Add an ADF Get Metadata/schema-inspection step plus a schema snapshot table and a validation activity before Copy for production use.

### Configuration drift between environments

Promote the same immutable config version/payload through DEV, TEST/UAT and PROD. Keep environment-specific linked-service references outside secrets in deployment parameter files. Compare a canonicalized `ConfigJson` hash and the relational fields during release validation; block promotion if the approved payload differs unexpectedly. Log who approved each version and when.

### Freshness SLA and 15-minute datasets

The registry stores `FreshnessSlaMinutes`; this starter does not dynamically create or change ADF triggers. For a 15-minute SLA, configure a frequent orchestration trigger (for example every 5 minutes), then add a due-work selector using `NextEligibleRunUtc`/last successful completion and alert when `SYSUTCDATETIME()` exceeds the SLA. Avoid launching a second run while the same tenant/pipeline is already RUNNING. ADF schedule triggers are deployment objects, so metadata changes should drive a controlled trigger-management process or a frequent dispatcher rather than pretending a SQL update automatically reschedules ADF.

## 8. Production hardening still required

- Add source and destination schema snapshots, schema-drift comparison and explicit `STRICT`/`ADD_NULLABLE`/`PAUSE` enforcement.
- Add incremental watermark read/commit logic. The sample currently demonstrates a full-load SQL Server copy; `LoadType` and `PipelineWatermark` are included as the extension points. Do not mark a config `INCREMENTAL` until its adapter implements a safe high-watermark query and commits the watermark only after copy and DQ succeed.
- Add idempotent load strategy (staging + transactional merge/upsert) and a retry/replay policy. Direct Copy into a target table is not a safe universal incremental strategy.
- Add freshness monitoring/alerting, run-duration metrics, SLA breach events and a concurrency/duplicate-run guard.
- Capture ADF activity error details in the failure path. The template uses a generic failure message; production can pass the activity error code/message into `usp_CompletePipelineRun`.
- Add row-level reject/quarantine handling, PII classification and retention policies where required.
- Review ADF JSON against the target factory's current schema and test in DEV before deployment; linked services, integration runtimes and permissions are environment-specific.

## 9. Useful operational metrics

- Pipeline success rate and failure rate by tenant, pipeline and environment.
- Freshness SLA compliance percentage and breach count.
- End-to-end duration, queue/wait duration, source rows read and destination rows written.
- DQ pass/fail/warn rate by rule and dataset.
- Time to onboard a dataset and number of custom code changes per onboarding.
- Configuration validation failures, rejected promotions and config drift count.
- Retry count, duplicate-run prevention count and recovery time.

These events can be published from `meta.PipelineEvent` to the monitoring and trust-scoring systems referenced by the brief.
