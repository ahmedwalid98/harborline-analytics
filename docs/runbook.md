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


### References

- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/compute/sql-warehouse/create
