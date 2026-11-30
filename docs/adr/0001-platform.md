# ADR-0001: Data Platform Selection

## Status

Proposed - pending workspace validation.

## Context

The logistics data engineering project requires a cloud
data platform to ingest, process, store, secure, and
visualize data over an eight-month development period.

The source APIs run on a local machine that cannot
accept inbound internet connections.

The platform must support:

- Low-cost development.
- Outbound-only data ingestion.
- Five-minute data freshness for Project 6.
- Row-level security and masking for Project 8.
- Business intelligence dashboards.
- Automated scheduling and monitoring.
- Git-based deployment.

## Options Considered

1. Databricks Free Edition.
2. Snowflake.

## 1. Cost After 30 Days and 8 Months

### Databricks

Databricks Free Edition:

- After 30 days: $0.
- After 8 months: $0.
- Subject to compute and fair usage quotas.
- No guaranteed production SLA.

Paid Databricks workspaces have separate pricing.

### Snowflake

Snowflake provides a 30-day trial with limited credits.

After the trial, continued usage requires a paid account.

Assuming an Enterprise X-Small warehouse at an
illustrative rate of $3 per credit:

- 30 minutes per day: $45 per month.
- 1 hour per day: $90 per month.
- 2 hours per day: $180 per month.

Estimated eight-month cost, assuming the first month
is covered by the trial:

- 30 minutes per day: $315.
- 1 hour per day: $630.
- 2 hours per day: $1,260.

Storage, serverless services, networking, and taxes
are excluded. Actual pricing depends on the region.

Decision: Databricks wins on long-term cost.

## 2. Data Ingestion

The Carrier API and other source systems run locally.

Neither cloud platform can directly access localhost.

A local Python ingestion agent will:

1. Poll the local APIs.
2. Handle authentication and pagination.
3. Save incremental checkpoints.
4. Retry failed requests.
5. Upload data through outbound HTTPS.
6. Prevent duplicate processing.

### Databricks

Use the Databricks SDK or Files API to upload JSON
or Parquet files into a Unity Catalog volume.

Process the files into Bronze, Silver, and Gold
Delta tables using Spark and SQL.

### Snowflake

Use the Snowflake Python Connector to upload files
to an internal stage using PUT.

Load staged files using COPY INTO.

Snowpipe Streaming is another option for
low-latency ingestion, with additional costs.

Both approaches avoid exposing the local machine
to inbound internet connections.

Decision: Both platforms are suitable.

## 3. Project 6: Five-Minute Freshness

### Databricks

Use local API polling and incremental processing
through Lakeflow Jobs or supported streaming pipelines.

Proposed latency budget:

- API polling: 60 seconds.
- Upload: 30 seconds.
- Processing: 150 seconds.
- Gold publication: 30 seconds.
- Safety buffer: 30 seconds.

Total target: 300 seconds.

Free Edition compute quotas may prevent continuous
operation.

Five-minute freshness will be tested during controlled
demonstration windows.

### Snowflake

Use Snowpipe Streaming or staged micro-batches,
combined with Streams and Tasks.

Five-minute freshness is technically achievable,
but continuous processing consumes credits.

The free trial cannot support eight months of
continuous operation.

Decision: Databricks for controlled demonstrations.

Neither platform guarantees continuous five-minute
freshness for free over eight months.

## 4. Project 8: Security and Masking

### Databricks

Use Unity Catalog for governance and access control.

Implement:

- User and group permissions.
- Table-level grants.
- Row filters where supported.
- Column masks where supported.
- Secured dynamic views as an alternative.

Example access requirements:

- Administrators: access all shipments.
- Carriers: access only their own shipments.
- Regional managers: access assigned regions.
- Analysts: access masked customer information.
- Authorized users: access sensitive information.

Consumers must not have direct access to underlying
unsecured tables.

Native policy availability and group management
must be verified in the Free Edition workspace.

### Snowflake

Use:

- Role-based access control (RBAC).
- Row access policies.
- Dynamic data masking.
- Secure views.
- Database and schema privileges.

Native row access and masking policies require
Enterprise Edition or higher.

Decision: Databricks, subject to security validation.

## 5. Dashboards

### Databricks

Use native AI/BI Dashboards connected to Gold tables
through a SQL warehouse.

### Snowflake

Use Snowsight dashboards or Streamlit applications.

### Alternative

Power BI Desktop can provide additional local
business intelligence reports at no licensing cost.

Cloud sharing may require paid licensing.

Decision:

- Primary: Databricks AI/BI Dashboards.
- Optional: Power BI Desktop.

Dashboard KPIs:

- Total shipments.
- On-time delivery rate.
- Average transit time.
- Carrier performance.
- Delivery exceptions.
- Shipment status.
- Data freshness.

## 6. Scheduling, Monitoring and Git Deployment

### Databricks

Scheduling:

- Apache Airflow for local API extraction.
- Lakeflow Jobs for cloud transformations.

Monitoring:

- Job run history.
- Pipeline execution logs.
- Data quality checks.
- Freshness metrics.
- Failed ingestion records.
- Duplicate event detection.

Deployment:

- GitHub repository for version control.
- Databricks CLI.
- Declarative Automation Bundles.
- GitHub Actions for automated testing.
- Automated deployment where authentication permits.

Deployment commands:

    databricks bundle validate
    databricks bundle deploy
    databricks bundle run logistics_pipeline

### Snowflake

Scheduling:

- Windows Task Scheduler for local extraction.
- Snowflake Tasks for cloud processing.
- Streams for incremental changes.

Monitoring:

- Task history.
- Query history.
- Warehouse usage.
- Credit consumption.
- Resource monitors.

Deployment:

- GitHub repository.
- Snowflake CLI.
- Version-controlled SQL migrations.
- GitHub Actions.

Decision: Databricks.

## 7. Final Decision

Select Databricks Free Edition as the primary
data engineering platform.

The selected architecture is:

    Local Source APIs
          |
    Python Ingestion Agent
          |
    Outbound HTTPS
          |
    Unity Catalog Volume
          |
    Bronze Delta Tables
          |
    Silver Delta Tables
          |
    Gold Delta Tables
          |
    Databricks AI/BI Dashboards
          |
    Optional Power BI Desktop

## Reasons for Selection

- No recurring platform cost within free quotas.
- Supports Python, PySpark, and SQL.
- Supports Delta Lake and medallion architecture.
- Supports cloud-based data processing.
- Supports governance through Unity Catalog.
- Provides native dashboards.
- Supports Git-based development and deployment.
- Suitable for an eight-month learning project.

## Rejected Options

### Snowflake

Rejected as the primary platform because:

- The free trial expires after 30 days.
- Continued usage requires payment.
- Continuous processing increases compute costs.
- Native row access and masking require
  Enterprise Edition or higher.

Snowflake remains a suitable alternative for
future learning or funded production workloads.

### Paid Databricks

Rejected because the project currently prioritizes
zero recurring platform costs.

May be reconsidered if Free Edition quotas prevent
the project from meeting its requirements.

### Power BI as the Primary Platform

Rejected because Power BI is a reporting tool,
not a complete data engineering platform.

It remains an optional visualization layer.

## Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Free compute quotas | Use incremental processing and controlled test windows |
| Local machine offline | Persist checkpoints and resume ingestion |
| Duplicate events | Use event IDs and idempotent MERGE operations |
| API failures | Implement retries and exponential backoff |
| Credential exposure | Store secrets outside Git |
| Freshness violations | Measure end-to-end latency and log violations |
| Security feature limitations | Validate policies and secured views |
| Deployment restrictions | Use authenticated local CLI deployment initially |

## Validation Criteria

- Confirm the workspace is Databricks Free Edition.
- Successfully upload local API data.
- Implement Bronze, Silver, and Gold tables.
- Measure end-to-end freshness.
- Demonstrate five-minute freshness during testing.
- Validate row-level security with separate identities.
- Validate sensitive column masking.
- Publish a working dashboard.
- Deploy jobs from Git.
- Confirm zero recurring platform costs.

## Consequences

The project can continue without recurring platform
charges while operating within Free Edition limits.

Continuous production workloads and guaranteed
five-minute freshness may require a paid platform.

The decision will be reviewed if free-tier limitations
prevent the project from meeting its requirements.

## References

- https://www.databricks.com/learn/free-edition
- https://www.databricks.com/product/pricing
- https://docs.databricks.com/
- https://www.snowflake.com/en/pricing/
- https://docs.snowflake.com/
