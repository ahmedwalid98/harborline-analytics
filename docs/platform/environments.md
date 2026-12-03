# Platform Environments — DATA-13

## Platform

- Selected platform: Databricks
- Edition: Free Edition
- Platform decision: ADR-0001

## Environment separation

Development and production are separated to prevent development activities from affecting trusted production data.

### Development
- Catalog: harborline_dev
- Purpose: Development and testing.

### Production
- Catalog: harborline_prod
- Purpose: Approved pipelines and trusted data.

## Data layers

- Bronze: Raw source data.
- Silver: Validated and transformed data.
- Gold: Business-ready data.

## Naming conventions

- Catalogs: harborline_dev and harborline_prod.
- Schemas: bronze, silver and gold.
- Tables: lowercase snake_case.
- Service identities: sp_harborline_dev and sp_harborline_prod.

## Access management

Describe the actual permissions assigned to personal accounts and pipeline identities.

## Deployment policy

Production changes should be deployed through merged pull requests. Automated enforcement will be implemented when CI/CD is introduced.

## Free-tier limitations

Document verified platform limitations, their impact and the intended mitigation.

## Verification

Record the results of catalog, schema and permission checks.
