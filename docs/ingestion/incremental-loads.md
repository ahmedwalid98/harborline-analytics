# WMS Incremental Ingestion

**Ticket:** DATA-23
**Related ADR:** ADR-0003 — WMS Ingestion Strategy
**Component:** Ingestion
**Source:** PostgreSQL WMS
**Destination:** Databricks Bronze

## 1. Overview

The incremental ingestion pipeline extracts new and modified records from WMS tables without performing a full extraction during every run.

The implementation extends the existing configuration-driven ingestion framework with persistent watermarks, overlapping extraction windows, record-level deduplication, warehouse-specific timezone handling and additive schema evolution.

Tables configured for full extraction continue to use the existing full-load strategy.

## 2. Objectives

- Reduce extraction time and unnecessary source database workload.
- Capture new and modified source records.
- Preserve historical record versions in Bronze.
- Prevent duplicate records caused by overlapping extraction windows and retries.
- Recover failed ingestion runs without losing extraction progress.
- Handle warehouse-local timestamps and daylight saving time.
- Detect and report source schema changes.

## 3. Configuration

The ingestion strategy is controlled through the table configuration rather than hardcoded into the pipeline.

Example configuration:

```yaml
- schema: wms
  name: license_plate
  load_mode: incremental
  watermark_column: mod_ts
  warehouse_column: warehouse_id
  overlap_minutes: 30
  initial_watermark_utc: "2026-01-01T00:00:00+00:00"
  columns: "*"
  hashed_columns: "*"
```

The initial watermark shown above is illustrative. Actual initial watermarks must be aligned with the completed backfill to avoid gaps in historical coverage.

| Parameter | Description |
|---|---|
| load_mode | Determines whether the extraction is full or incremental. |
| watermark_column | Source column used to detect changes. |
| warehouse_column | Identifies the warehouse associated with a record. |
| warehouse_join | Defines an indirect warehouse relationship when required. |
| overlap_minutes | Amount of time reprocessed between extraction windows. |
| initial_watermark_utc | Starting checkpoint when no persisted watermark exists. |
| columns | Source columns permitted for extraction. |
| hashed_columns | Source columns included in record hash generation. |

Explicit column allowlists are maintained for tables containing sensitive information.

## 4. Watermark Management

Watermarks are persisted in a Delta control table:

```text
harborline_dev.bronze.ingestion_watermarks
harborline_prod.bronze.ingestion_watermarks
```

Each incremental checkpoint is identified by the source schema, source table, warehouse scope and watermark column.

Watermarks are stored as UTC timestamps to provide a consistent reference across warehouses operating in different time zones.

### Watermark lifecycle

1. Retrieve the last successful checkpoint.
2. Use the configured initial watermark if no checkpoint exists.
3. Calculate the extraction window with an overlap.
4. Convert the extraction boundaries to warehouse-local timestamps.
5. Extract and stage source records.
6. Load records into Bronze.
7. Validate the loaded records.
8. Persist the successful extraction checkpoint.

The watermark is updated only after successful loading and validation.

A failed extraction, upload, merge or validation must not advance the watermark.

The watermark update uses a Delta MERGE operation that prevents an older checkpoint from replacing a newer one.

### Checkpoint strategy

The pipeline stores the successful extraction-window boundary rather than the maximum observed source modification timestamp.

This allows checkpoints to advance during successful empty extraction windows and provides a consistent reference for warehouse-specific scheduling.

## 5. Extraction Windows and Late Transactions

Incremental records are selected using a half-open extraction window:

```sql
WHERE mod_ts >= window_start
  AND mod_ts < window_end
```

The lower boundary is inclusive, while the upper boundary is exclusive.

An overlap is applied to the previous successful checkpoint to reduce the risk of missing transactions that commit after an earlier extraction has started.

Example:

| Parameter | Value |
|---|---|
| Previous checkpoint | 10:00 UTC |
| Configured overlap | 30 minutes |
| Next UTC window start | 09:30 UTC |
| Next UTC window end | 11:00 UTC |

Previously extracted records may appear again within the overlapping period. These records are handled by the Bronze deduplication mechanism.

Source counting and extraction are performed within a read-only PostgreSQL REPEATABLE READ transaction to maintain a consistent source snapshot.

The overlap reduces the risk of missing late transactions but does not guarantee the capture of transactions delayed beyond the configured window.

## 6. Warehouse Timezone Handling

WMS audit timestamps represent warehouse-local time rather than UTC.

Using a single local timestamp checkpoint for all warehouses could cause incorrect extraction boundaries and missed records.

To address this, the pipeline maintains separate UTC checkpoints for each warehouse and incremental table.

Warehouse timezone information is retrieved from the WMS warehouse reference data and processed using Python's `zoneinfo` module.

For example, the same UTC checkpoint can represent different local times:

| Warehouse timezone | UTC checkpoint | Local time in January |
|---|---|---|
| Africa/Cairo | 18:00 | 20:00 |
| America/New_York | 18:00 | 13:00 |
| Europe/London | 18:00 | 18:00 |

The pipeline converts UTC extraction boundaries into the appropriate warehouse-local timestamps before querying PostgreSQL.

Tables without a direct warehouse identifier use a configured parent-table relationship to determine their warehouse scope.

All warehouse extractions for a given source table are loaded into the same Bronze table.

### Daylight Saving Time

Daylight saving time introduces two challenges:

- During the spring transition, certain local timestamps do not exist.
- During the autumn transition, certain local timestamps occur twice.

Because source timestamps do not contain timezone offsets, repeated local timestamps cannot always be mapped to a unique UTC instant.

The pipeline uses UTC checkpoints, warehouse-specific timezone conversion and conservative local extraction-window padding to reduce the risk of missing records during DST transitions.

Additional records retrieved because of this padding are handled through record-level deduplication.

The original warehouse-local timestamps are preserved in Bronze.

## 7. Record-Level Deduplication

Bronze follows an append-only ingestion strategy that preserves observed historical record versions.

Using only the source primary key as a merge condition would prevent the ingestion of subsequent versions of an existing record.

Using only the ingestion run ID would prevent duplicate retries but would not prevent duplicates across overlapping extraction windows.

For incremental tables, the pipeline generates a SHA-256 hash representing the selected source record values.

The hash generation process:

1. Select the configured hash columns.
2. Sort column names to ensure consistent ordering.
3. Serialize source values into a deterministic JSON representation.
4. Generate a SHA-256 hash.
5. Store the result in `_record_hash`.

Ingestion metadata is excluded from hash generation because its values may change between runs.

### Incremental merge strategy

```sql
MERGE INTO bronze_target AS t
USING staged_records AS s
ON t._record_hash = s._record_hash
WHEN NOT MATCHED THEN INSERT ...
```

Identical record representations are skipped, while modified records with different hashes are inserted as new historical versions.

Duplicate hashes within the staged extraction are also removed before the merge.

Full-load tables continue to use `_run_id` for batch-level idempotency.

## 8. Ingestion Metadata

The pipeline maintains the following technical metadata:

| Column | Description |
|---|---|
| _run_id | Identifies the ingestion run that inserted the record. |
| _ingested_at | UTC timestamp associated with the extraction. |
| _record_hash | SHA-256 representation of an incremental source record. |

These columns support traceability, validation, deduplication and failure recovery.

Databricks-generated metadata, such as `_rescued_data`, is excluded from source schema comparison.

## 9. Schema Evolution

WMS releases may introduce additional source columns.

The pipeline implements additive schema evolution to accommodate permitted new columns without rebuilding Bronze tables or deleting historical records.

### Schema evolution process

1. Retrieve PostgreSQL source column definitions.
2. Retrieve Databricks target column definitions.
3. Exclude ingestion and platform-generated metadata.
4. Apply the configured source column allowlist.
5. Normalize and compare source and target data types.
6. Report detected schema differences.
7. Add permitted new columns to the target.
8. Continue extraction and loading.

### Schema change policy

| Change | Behaviour |
|---|---|
| New permitted column | Add to Bronze and report in logs. |
| Excluded column | Report without extracting it. |
| Removed source column | Stop ingestion and require review. |
| Missing required column | Stop ingestion. |
| Compatible type widening | Report and continue. |
| Incompatible data type | Stop ingestion and require review. |
| Missing target table | Create during the initial load. |

Compatible type widening includes PostgreSQL SMALLINT being stored as Databricks BIGINT.

New columns are added as nullable columns to preserve existing historical records.

The pipeline does not automatically drop columns, rename columns or change existing target data types.

### Schema evolution and hashing

When a new column becomes part of the hash configuration, the resulting record hash may change even if the existing business values remain unchanged.

The pipeline treats the expanded schema as a new record representation.

Existing historical hashes are preserved. This may introduce additional historical versions during the first overlapping extraction following a schema change.

### Compatibility with older staged files

The Bronze merge dynamically generates its insert column list using the actual staged Parquet schema.

This allows older staged files to be loaded after additive target schema evolution, provided omitted target columns are nullable.

Unexpected staged columns and omitted non-nullable target columns cause the load to fail rather than silently discard data.

## 10. Manifest-Based Failure Recovery

Each extraction produces a manifest containing the metadata required to recover and validate the run.

Incremental manifests are scoped by table, run ID and warehouse.

Example staging structure:

```text
staging/
└── wms_order_header/
    └── run_id/
        └── warehouse_id/
            ├── manifest.json
            └── attempt_id/
                ├── part_00001.parquet
                └── part_00002.parquet
```

The manifest records information including:

- Run ID and source table.
- Warehouse identifier and timezone.
- Extraction-window boundaries and UTC checkpoint.
- Source and extracted row counts.
- Extraction start and end timestamps.
- Staged file paths.
- Load mode and hash configuration.
- Discovered source schema and selected columns.

A completed manifest is written after extraction and staging have successfully finished.

When a failed run is restarted using the same run ID, the pipeline reuses the existing manifest and staged files instead of extracting a different source snapshot.

If Bronze loading succeeded but watermark persistence failed, the existing merge strategy prevents previously loaded record representations from being inserted again during recovery.

## 11. Data Validation

Validation is performed before and after Bronze loading.

### Before loading

- Source row count matches extracted row count.
- Staged row count matches the manifest.
- Manifest identity and warehouse scope are valid.
- Required ingestion metadata is present.
- Staged columns are compatible with the target schema.

### After loading

For full loads, the number of Bronze records associated with the run ID must match the extracted source count.

For incremental loads, validation checks that every distinct staged record hash exists in Bronze.

The incremental validation does not require the number of newly inserted rows to equal the source count because previously loaded records may have been retrieved through overlapping extraction windows.

Watermarks are advanced only after successful validation.

## 12. Testing

The following scenarios form the acceptance testing coverage for DATA-23.

| Test scenario | Expected result |
|---|---|
| Normal incremental extraction | New record versions are loaded. |
| Watermark persistence | Checkpoint survives pipeline restarts. |
| Failed ingestion | Watermark remains unchanged. |
| Same run ID retry | Existing staged files are reused without duplicate insertion. |
| Overlapping extraction windows | Previously observed record hashes are skipped. |
| Modified source record | New historical version is inserted. |
| Concurrent simulator activity | Changes within the supported overlap are captured. |
| Empty extraction window | Successful checkpoint advances. |
| Multiple warehouse timezones | Independent local extraction windows are generated. |
| DST transition | Relevant local timestamp ranges are covered. |
| Additive schema change | Permitted new column is reported and loaded. |
| Excluded source column | Column is not ingested. |
| Compatible data type widening | Ingestion continues. |
| Older manifest after schema evolution | Previously staged records remain loadable. |

Acceptance checks were marked complete during development. Detailed execution logs, row counts and test run identifiers should be retained as supporting evidence.

## 13. Known Limitations

- Changes that do not update the configured audit timestamp may not be detected.
- Transactions committed outside the effective overlap window may be missed.
- Timestamp-based extraction does not detect physical source deletions.
- Ambiguous warehouse-local timestamps cannot always be mapped to an exact UTC instant.
- Conservative DST padding increases extraction volume.
- Schema expansion may produce additional historical record versions.
- Complex data types, decimal precision and Parquet type inference require further schema handling.
- Source schema discovery and extraction are not currently guaranteed to occur within the same transaction.
- Concurrent ingestion runs for the same table and warehouse scope require additional coordination.
- Schema comparison reports existing excluded columns as well as newly excluded columns.

Periodic reconciliation and dedicated hard-delete detection strategies are required to address limitations that timestamp-based ingestion cannot resolve.

## 14. Conclusion

The incremental ingestion framework reduces repeated full-table extraction while maintaining recoverability, traceability and historical record preservation.

Persistent UTC watermarks, warehouse-specific extraction windows, overlapping reads, record hashing and manifest-based recovery provide the foundation for reliable batch ingestion.

Additive schema evolution allows the pipeline to accommodate supported WMS schema changes while maintaining control over the data permitted into Bronze.

The framework remains configuration-driven and can be extended to additional WMS tables without implementing separate ingestion scripts for each table.
