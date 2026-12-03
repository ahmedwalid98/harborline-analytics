# Harborline Analytics

Data platform and department dashboards for Harborline Logistics, a fictional third-party logistics company. Practice
program; all data is simulated.

The simulator that produces the source data lives in its own folder (`harborline-lab`) and is not part of this repository.

## What's here

| Folder | What goes in it |
|---|---|
| `docs/adr/` | Architecture decision records, starting with `0001-platform.md` |
| `docs/metrics/` | Every metric definition agreed, with its owner |
| `docs/setup/` | Every setup step require |
| `ingestion/` | Future data ingestion pipeline |
| `transform/` | SQL transformation and code tests |
| `tests/` | Automated data and code tests |
| `orcherstratiom/` | Ocherstrate and monitored the pipeline|
| `infra/` | Project infrasturcture |
| `dashboards\` | Dashboards to see the metrics |

Add `ingestion/`, `transform/`, `orchestration/`, `infra/`, `dashboards/` and `tests/` as the work needs them.

## How work happens

One branch per ticket (`feat/DATA-<n>-short-slug`), Conventional Commits carrying the ticket key, a pull request with
self-review, and `main` protected. Secrets never go in this repository: pre-commit scans every commit.


## Pre-commit hooks

This repository uses pre-commit to enforce
security and code-quality standards.

### Installation

After cloning the repository, run:

```bash
pip install pre-commit
pre-commit install
```

### Run checks manually

```bash
pre-commit run --all-files
```

### Configured tools

- Gitleaks: secret detection.
- Ruff: Python linting and formatting.
- SQLFluff: SQL linting.

Hook versions are pinned in
`.pre-commit-config.yaml`.

Do not bypass hooks using `--no-verify`

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for
branch naming, commit conventions, pull request
requirements and release policies.

See [CHANGELOG.md](CHANGELOG.md) for notable
project changes.



## Architecture Decision Records

Significant architectural decisions are documented
using Architecture Decision Records (ADRs).

See the [ADR index](docs/adr/README.md) for
decision history, status definitions and the
ADR template.
