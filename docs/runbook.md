# Harborline Operations Runbook

## Secret rotation — DATA-14

### Objective

Rotate a credential without exposing secret values or disrupting dependent workloads.


### Procedure

1. Identify workloads using the credential.
2. Verify connectivity before rotation.
3. Generate a replacement credential.
4. Update the appropriate secret store.
5. Verify connectivity with the replacement credential.
6. Revoke the previous credential.
7. Verify that the previous credential is no longer valid.

### Results

| Verification | Result |
|---|---|
| Connectivity before rotation | Approved |
| Replacement credential configured | Approved |
| Connectivity after rotation | Approved |
| Old credential revoked | Approved |
| Old credential rejected | Approved |

### Recovery procedure

If the replacement credential fails, investigate its permissions and configuration. Restore connectivity using an authorized valid credential.

### Lessons learned

Record any issues encountered and improvements identified during the rotation drill.

No actual credential values are recorded in this runbook.



## Cost Management and Compute Guardrails

Related ticket: DATA-16

### Platform

- Platform: Databricks Free Edition
- Subscription cost: $0
- Compute model: Serverless
- Approved monetary budget: $0
- Paid upgrades require prior approval.

### Compute Guardrails

- SQL warehouse size: 2X-Small.
- SQL warehouse auto-stop target: 5 minutes.
- Minimum and maximum cluster count: 1, where configurable.
- Notebook and job compute use platform-managed serverless resources.
- Unnecessary scheduled workloads must remain disabled.
- Compute must not remain running unnecessarily.

Actual configuration and verification results: [Record results.]

### Free-Tier Quotas

| Resource | Limit |
|---|---|
| SQL warehouses | 1 |
| Warehouse size | 2X-Small |
| Concurrent job tasks | 5 |
| Active Lakeflow pipelines | 1 per pipeline type |
| Workspaces | 1 |
| Metastores | 1 |
| Notebook compute | Platform-managed usage limits |
| Custom compute | Not supported |

### Quota Exhaustion

When the fair-usage compute quota is exceeded, compute resources may become unavailable until the end of the day or, in extreme cases, until the end of the month.

Stored data and workspace settings are preserved.

When a resource-count or concurrency limit is reached, reduce concurrent workloads or release unused resources before retrying.

The exact daily compute allowance and reset hour are not specified in the official Free Edition limitations documentation.

### Budget Monitoring

Databricks Free Edition uses platform-enforced quotas as the primary spending guardrail.

Where native budget alerts are unavailable, daily usage monitoring is used as the operational equivalent.

Usage monitoring includes SQL query counts, warehouse uptime, notebook execution duration, job runs and quota warnings.

### Incident Procedure

If a quota is exceeded:

1. Record the error message and timestamp.
2. Stop unnecessary workloads.
3. Notify Sam Okafor if project delivery is affected.
4. Record the expected recovery window.
5. Resume work after the quota resets.
6. Review the workload to prevent repeated exhaustion.

Do not upgrade to a paid plan without approval.


WMS Historical Backfill — DATA-21

Objective

Perform the initial full historical load of WMS data into the production Bronze layer and load a smaller representative dataset into the development environment.

Implementation

The existing configuration-driven ingestion pipeline developed in DATA-20 was extended to support configurable target environments.

The same ingestion pipeline is used for development and production without duplicating the ingestion logic.

Environment Configuration

Environment

Target catalog

Data scope

Development

harborline_dev

Representative subset

Production

harborline_prod

Full historical dataset

Development Subset

Selected tables: [Enter tables]

Selected data range: [Enter range]

Selection strategy: [Explain how records were selected]

Reason: Reduce storage and compute consumption while providing sufficient data for development and testing.

Production Backfill Results

Tables were processed in the following order: [Enter loading order].

Table

Source rows

Landed rows

Duration

Data size

Status

warehouse

—

—

—

—

—

owner

—

—

—

—

—

sys_release

—

—

—

—

—

order_header

—

—

—

—

—

order_line

—

—

—

—

—

Resource Consumption

Metric

Result

Total execution duration

—

Total source data size

—

Total staged Parquet size

—

Total Bronze data size

—

Peak local memory usage

—

Peak local CPU utilization

—

Compute or credits consumed

—

Quota before execution

—

Quota after execution

—

Failure Recovery and Idempotency

The pipeline uses a unique run ID and a manifest to track completed extractions.

When an existing run ID is supplied, the pipeline reuses the previously staged data rather than extracting the same dataset again.

Bronze loading uses the run ID to prevent duplicate ingestion of the same completed batch.

Test scenario

Expected result

Actual result

Initial execution

All expected records loaded

—

Retry with the same run ID

No duplicate records

—

Interrupted backfill

Completed extraction reused

—

Source-to-target reconciliation

Row counts match

—

Environment isolation

Data lands in the selected environment

—

Limitations

Platform: Databricks Free Edition.

Compute monitoring limitations: [Describe unavailable metrics, if any].

Known pipeline limitations: [Enter any remaining limitations].

Conclusion

[Summarize whether the backfill completed successfully, whether all row counts were reconciled, and whether restartability was verified.]
### References

- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/compute/sql-warehouse/create
