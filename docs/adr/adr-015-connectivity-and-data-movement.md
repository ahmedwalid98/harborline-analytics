# ADR-NNNN — Connectivity and Data Movement

## Status

Proposed

## Context

Harborline's source systems run on-premises, including PostgreSQL in Docker, a landing files directory and two source APIs.

Our selected cloud platform, Databricks, cannot connect directly to these sources because inbound internet connections are prohibited under Kevin O'Hara's network security requirements.

Data must be transferred securely to the cloud while respecting consumer PII handling requirements and maintaining separation between development and production environments.

## Decision

We will adopt an outbound-only, push-based ingestion architecture.

A Python ingestion process running on-premises will:

- Extract data from PostgreSQL using the read-only `etl_reader` account.
- Read files from the local landing directory.
- Poll both local source APIs.
- Apply approved consumer PII filtering before transmission.
- Upload approved data to Databricks over HTTPS.

Databricks will receive the data in a cloud landing area and process it through the Bronze, Silver and Gold layers.

No inbound internet connections or port forwarding will be required.

## Architecture Diagram

```mermaid
flowchart TD
    subgraph OnPrem["On-premises"]
        A[PostgreSQL Docker]
        B[Landing files]
        C[Two source APIs]
        A --> D[Python ingestion]
        B --> D
        C --> D
        D --> E[PII filtering]
    end

    E -->|Outbound HTTPS TLS - TCP 443| F

    subgraph Cloud["Databricks"]
        F[Landing area]
        F --> G[Bronze]
        G --> H[Silver]
        H --> I[Gold]
    end
```

## Source Data Movement

| Source | On-premises processing | Cloud processing |
|---|---|---|
| PostgreSQL | Extract records using `etl_reader` | Ingest approved extracts into Bronze |
| Landing files | Read, validate and filter local files | Receive approved files and ingest into Bronze |
| Source API 1 | Poll the local API and filter responses | Ingest approved records into Bronze |
| Source API 2 | Poll the local API and filter responses | Ingest approved records into Bronze |

Only approved data will cross the network boundary. Source credentials and restricted consumer PII will remain on-premises.

The exact Databricks upload interface will be verified before ingestion implementation.

## Network Requirements

| Component | Requirement |
|---|---|
| PostgreSQL | `localhost:5432` |
| Source APIs | `localhost:8080` |
| Network binding | Keep `HL_BIND_ADDR=127.0.0.1` |
| Databricks connectivity | Outbound HTTPS over TCP 443 |
| Inbound internet access | Not permitted |
| Port forwarding | Not permitted |
| Database authentication | Read-only `etl_reader` account |
| Credentials | Stored outside version control |
| TLS | Certificate verification enabled for external HTTPS connections |

## Credential Management

| Credential | Where it is used | Purpose |
|---|---|---|
| PostgreSQL credentials | On-premises ingestion process | Read source database records |
| Source API credentials, where required | On-premises ingestion process | Authenticate source API requests |
| Databricks service identity credentials | On-premises ingestion process | Authenticate outbound cloud uploads |
| Cloud pipeline identity | Databricks | Process data within the authorized environment |

Source integrations must use read-only service accounts. Cloud ingestion identities must have only the permissions required to upload data to their designated environment.

Secrets must be stored in a vault or environment variables and must never be committed to source control.

## Security and Governance

- Analysts must never have access to clear consumer PII.
- Any future requirement for clear consumer PII must have a documented business justification and security review.
- Access exceptions must specify who requires access, why access is required and when it expires, with a maximum duration of 90 days.
- Consumer PII retention is limited to 24 months.
- Erasure requests must be handled within 30 days.
- Client-facing data must be isolated by client.
- Consignee geography in client-facing data must be limited to city and state.
- Access roles must be assigned to groups.
- External data transfers must use HTTPS with TLS certificate verification enabled.
- Restricted consumer PII must be filtered before leaving the on-premises environment.

## Consumer PII Inventory

Source: `wms.order_header`

| Column | Classification | Cloud transfer decision |
|---|---|---|
| `ship_to_city` | Confidential | Allowed as-is |
| `ship_to_state` | Confidential | Allowed as-is |
| `ship_to_postal` | Confidential | Allowed as-is |
| `ship_to_country` | Confidential | Allowed as-is |
| `ship_to_name` | Restricted | Exclude |
| `ship_to_company` | Restricted | Exclude |
| `ship_to_address1` | Restricted | Exclude |
| `ship_to_address2` | Restricted | Exclude |
| `ship_to_phone` | Restricted | Exclude |
| `ship_to_email` | Restricted | Exclude |

Restricted fields must never be transferred in clear text.

Although on-premises tokenization is permitted under the supplied requirements, exclusion is the selected approach for the current use case because these fields are not required for analytics.

Confidential geographical fields may be transferred as-is but remain subject to access controls. Client-facing outputs must expose only city and state for consignee geography.

The remaining source schemas, landing files and API payloads must also be checked for consumer PII before ingestion is implemented.

## Alternatives Considered

### Direct cloud-to-source connectivity

Rejected because it would require connectivity to on-premises systems that is incompatible with the no-inbound-ports requirement.

### VPN or private network connectivity

Not selected for the initial release because it introduces additional infrastructure and operational complexity.

### Outbound-only ingestion

Selected because it respects the network restrictions, enables local PII filtering and avoids exposing source systems to the internet.

## Consequences

### Benefits

- No inbound internet ports are required.
- Source systems remain isolated from the public internet.
- Restricted consumer PII is removed before cloud transfer.
- Source credentials remain on-premises.
- The architecture supports separate development and production environments.

### Limitations

- Ingestion depends on the availability of the on-premises execution environment.
- Failed transfers require retry and recovery mechanisms.
- Future implementation must prevent duplicate ingestion.
- Cloud authentication and upload capabilities must be verified against Databricks Free Edition limitations.

## Stakeholder Review

Kevin O'Hara — Infrastructure

Review status: Approved
Approval date: 2026-12-06

Kevin O'Hara approved the outbound-only, push-based ingestion architecture from an infrastructure and connectivity perspective.

The approved architecture satisfies the following requirements:

No inbound internet connections or port forwarding.

Local source services remain bound to the loopback interface.

Databricks connectivity uses outbound HTTPS over TCP 443.

PostgreSQL access uses the read-only etl_reader account.

Credentials are stored securely outside version control.

TLS certificate verification remains enabled.

The developer reported successful integration tests against all source systems. Test results must be retained as supporting evidence.

No outstanding infrastructure design blockers were identified. Security and data governance approval remains a separate requirement.

### Mei Tanaka — Security and Data Governance

PII handling requirements recorded:

- Confidential geographical fields may be transferred as-is.
- Restricted consumer identifiers must never be transferred in clear text.
- Exclusion is preferred for the current analytics use case.
- Client-facing consignee geography is limited to city and state.

- Any secret committed to a repository is treated as leaked and must be rotated.



- MFA is mandatory for all cloud accounts and code hosts.



- Salesforce contacts, employee information and financial data are Confidential; reference data is Internal.



- For erasure, mask affected data in Silver, Gold and new exports; where Bronze contains tokenised PII, delete the token map or key rather than the rows.



- If a data leak occurs, stop delivery and notify me within one hour, identifying the affected rows, columns and owners.

Review status: Security policy and PII handling approach approved by Mei Tanaka on 6 December 2026. Technical implementation review and confirmation of the complete source PII inventory remain pending.

## Related Ticket

DATA-15 — Connectivity and Data Movement
