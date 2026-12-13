# ADR-0003 — WMS Ingestion startegy

## Status

Proposed

## Context

The WMS database contains tables with different structures, data volumes and change patterns.

- Some tables contain audit columns, such as mod_ts, that can be used to track changes.

- Other tables, such as order_line, do not contain audit columns.

- Application-managed timestamps are not always reliable because direct SQL updates may not update them.

- Some tables, such as inventory_txn, are append-only.

- Physical deletions occur in several WMS tables.

- Source timestamps are stored in warehouse local time without timezone information.

- Large extractions must run between 20:00 and 01:30 warehouse local time to avoid interfering with housekeeping.

These differences make a single ingestion strategy unsuitable for all WMS tables. Therefore, ingestion strategies must be selected individually based on table size, change patterns, data reliability and extraction cost.

## Decision

We will adopt four ingestion strategies based on each WMS table's size, change patterns and available change signals.

- Full snapshot: Used for small tables where the extraction cost is low. This approach avoids relying on audit timestamps and allows inserts, updates and physical deletions to be detected through snapshot comparison.

- Timestamp-based incremental: Used for tables containing mod_ts to reduce extraction volume. Persistent watermarks, overlapping extraction windows and periodic reconciliation will mitigate timestamp reliability issues.

- Parent-driven incremental: Used for child tables without audit columns when changes to child records are reflected in the parent table's mod_ts. All child records associated with affected parent records will be extracted.

- Incremental append: Used for append-only tables, such as inventory_txn, using a suitable creation timestamp as the extraction signal, with overlapping windows and duplicate prevention.

Full snapshot reconciliation will be performed periodically where incremental strategies cannot guarantee complete change detection.

All extracted data will be preserved in the append-only Bronze layer, while downstream processing will handle record-level inserts, updates and deletions.
## Alternatives

Describe the other approaches considered, including their advantages, disadvantages and reasons for not selecting them.


### Per-table ingestion strategy

| Table | Grain | Primary key | Change signal | Delete behaviour | Ingestion strategy | Frequency | Expected daily volume |
|---|---|---|---|---|---|---|---|
| warehouse | One row per warehouse | warehouse_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 8 rows/run (~1.14 rows/day) |
| owner | One row per owner | owner_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 60 rows/run (~8.57 rows/day) |
| owner_warehouse | One row per owner-warehouse association | (owner_id, warehouse_id) | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 77 rows/run (11 rows/day) |
| sys_release | One row per system release | release_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 1 row/run (~0.14 rows/day) |
| carrier_service | One row per carrier service |  service_id | Sanpshot comparison |  Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 22 row/run (~3.14 rows/day) |
| zone | One row per warehouse zone | zone_id | Sanpshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 40 row/run (~5.7 rows/day) |
| carrier | One row per carrier | carrier_id | Sanpshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 13 row/run (~1.8 rows/day) |
| app_user | One row per user | user_id | Sanpshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 251 row/run (~35.8 rows/day) |
| billing_rate | One row per owner's rate | rate_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Daily | 673 rows/day |
| location | One row per warehous location in each zone | location_id |Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 25591 row/run (~3655.8 rows/day) |
| asn_header | One row per ASN | asn_id | Snapshot comparison | Physical; cancelled before arrival | Full snapshot | Daily | 31,173 rows/day |
| asn_line | One row per ASN line | (asn_id, line_nbr) | Parent header changes | Unknown; monitored through reconciliation | Parent-driven incremental (pending confirmation) | Daily | TBD; 361,128 total source rows |
| receipt_header | One row per receipt | receipt_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Daily | 30,300 rows/day |
| receipt_line | One row per receipt line | (receipt_id, line_nbr) | Parent header changes | Unknown; monitored through reconciliation | Parent-driven incremental (pending confirmation) | Daily | TBD; 350,391 total source rows |
| material_uom | One row per material Unit of measure | (material_id, uom_code) | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Weekly | 86,604 rows/run (~12,372 rows/day) |
| material | One row per material | material_id | Snapshot comparison | Physical; SKUs created by mistake, if confirmed for this table | Full snapshot | Weekly | 28,868 rows/run (~4124 rows/day) |
| inventory | One row per inventory record | inventory_id | Snapshot comparison | Physical; zero-inventory cleanup | Full snapshot | Daily | 81,569 rows/day |
| inventory_txn | One row per inventory transaction | txn_id | create_ts | None expected; append-only ledger | Incremental append (pending confirmation) | Daily | TBD; 9,556,942 total source rows |
| return_header | One row per return | return_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Daily | 97085 |
| return_line | One row per return line | (return_id, line_nbr) | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Daily | 149788 |
| cycle_count | One row per cycle count | count_id | Snapshot comparison | Unknown; monitored through snapshot comparison | Full snapshot | Daily | 	142,362 rows/day |
| order_header | One row per order header | order_id | mod_ts | Unknown; monitored through snapshot comparison | Timestamp-based incremental with periodic reconciliation | Daily | ~2751 row/day; 988,253 total source rows |
| order_line | One row per order line | (order_id, line_nbr) | Parent header changes | Physical; cancelled order lines | Parent-driven incremental (pending confirmation) | Daily | TBD; 3830260 total source rows |
| license_plate | One row per license plate (LPN) | lpn_id | mod_ts | Unknown; monitored through reconciliation | Timestamp-based incremental with periodic reconciliation | Daily | ~1443 rows/day |
| task | One row per warehouse task | task_id | mod_ts | Physical; housekeeping deletes tasks older than 180 days | Timestamp-based incremental with periodic reconciliation | Daily | ~9204 rows/day |
| shipment | One row per shipment | shipment_id | mod_ts | Unknown; monitored through reconciliation | Timestamp-based incremental with periodic reconciliation | Daily | ~2958 rows/day |
| shipment_carton | One row per shipment carton | carton_id | mod_ts | Physical; voided cartons are deleted | Timestamp-based incremental with periodic reconciliation | Daily | ~2799 rows/day |
| billing_record | One row per billing record | billing_id | mod_ts | Physical; corrections before invoicing | Timestamp-based incremental with periodic reconciliation | Daily | ~4065 rows/day |

## Alternatives

### Full snapshots for all tables

This approach would simplify ingestion and change detection without relying on audit timestamps.

However, repeatedly extracting large tables such as `inventory_txn` and `order_line` would increase source database workload, network transfer, processing time and storage consumption.

### Timestamp-based incremental extraction for all tables

This approach would reduce extraction volume but is unsuitable for tables without audit timestamps. Application-managed timestamps may also fail to capture direct SQL corrections and physical deletions.

### Streaming Change Data Capture (CDC)

Streaming CDC could capture inserts, updates and physical deletions without relying on application-managed timestamps.

However, it would introduce additional infrastructure, source database configuration, replication management, monitoring and operational complexity.

At the current project stage, batch ingestion with periodic reconciliation provides a simpler starting point. Streaming CDC may be reconsidered if batch ingestion cannot meet future data freshness or completeness requirements.

## Edge cases and mitigation

| Edge case | Mitigation |
|---|---|
| Direct SQL updates without modifying `mod_ts` | Periodic full reconciliation using primary keys and record contents |
| Physical deletions | Compare source primary keys against existing active records |
| Late-committing transactions | Use overlapping extraction windows |
| DST repeated or missing hours | Preserve original local timestamps, use overlapping windows and document ambiguous timestamps |
| Warehouses in different time zones | Maintain warehouse-specific extraction windows and watermarks |
| Failed ingestion | Advance watermarks only after successful ingestion |
| Duplicate records from overlapping windows | Deduplicate records during downstream processing |
| Null modification timestamps | Monitor null timestamps and include affected records in reconciliation |
| Child changes not reflected in parent timestamps | Periodic reconciliation or full snapshot extraction |


## Consequences

### Positive consequences

- Reduced extraction volume for large transactional tables.
- Lower network transfer and source database workload.
- Simpler ingestion logic for small tables.
- Historical data preservation through the append-only Bronze layer.
- Detection of physical deletions through snapshot comparison and reconciliation.
- Improved recovery from failed ingestion runs through persistent watermarks and idempotent loading.

### Negative consequences

- Additional complexity from maintaining multiple ingestion strategies.
- Additional storage consumption from repeated full snapshots.
- Delayed detection of changes that are not reflected in audit timestamps.
- Additional extraction costs introduced by periodic reconciliation.
- Parent-driven incremental extraction depends on the reliability of parent change signals.
- Warehouse-specific time zones and daylight saving transitions increase watermark management complexity.
- Ingestion strategies may need to be revised as source tables grow.


### Reconciliation policy

Full snapshot tables will be reconciled after every successful extraction.

Timestamp-based and parent-driven incremental tables will undergo weekly full reconciliation, subject to source database performance and permitted extraction windows.

Append-only tables will undergo weekly completeness checks, with full reconciliation performed when discrepancies are detected.

Physical deletions will only be identified after a complete and successfully validated extraction of the relevant source scope.

Where parent change signals cannot be confirmed as reliable, full snapshot extraction will be used as a fallback, subject to extraction cost validation.
