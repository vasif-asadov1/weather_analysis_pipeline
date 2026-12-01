# Türkiye Weather & Air Quality Data Engineering Pipeline

An extensible, configuration-driven, end-to-end data engineering project for collecting, validating, storing, transforming, and analyzing historical weather and air-quality data across Türkiye.

## Project Status

**Under active development**

This repository contains the initial project infrastructure. Pipeline components will be implemented, tested, and documented progressively.

## Project Overview

The project aims to build a reliable and reproducible environmental data platform using modern data engineering practices.

The initial implementation focuses on 35 selected provincial centers across Türkiye's seven geographic regions, with hourly historical weather and air-quality data covering January 1, 2018, through October 25, 2026.

The architecture is designed to accommodate additional provinces, historical backfills, and incremental updates without requiring significant structural modifications.

## Objectives

- Develop modular and reusable Python ingestion components.
- Preserve original source data and metadata.
- Implement reliable API communication, validation, and recovery mechanisms.
- Establish a cloud-based analytical data warehouse using Snowflake.
- Implement Bronze, Silver, and Gold data layers.
- Develop incremental dbt transformations and data quality tests.
- Automate recurring ingestion using Apache Airflow.
- Build interactive analytical dashboards using Streamlit and Plotly.
- Support progressive geographic and temporal dataset expansion.
- Maintain reproducibility through dependency locking, automated testing, and technical documentation.

## Initial Data Scope

| Property | Specification |
|---|---|
| Country | Türkiye |
| Geographic regions | 7 |
| Initial provincial centers | 35 |
| Future provincial centers | 81 |
| Historical start date | 2018-01-01 |
| Historical end date | 2026-10-25 |
| Temporal resolution | Hourly |
| Source time zone | UTC |
| Weather variables | 14 |
| Air-quality variables | 8 |
| Raw storage format | JSON |

The initial dataset represents the first implementation milestone rather than a permanent geographic or temporal limitation.

## Data Sources

| Source | Dataset | Purpose |
|---|---|---|
| [TürkiyeAPI](https://turkiyeapi.dev/) | Provincial reference data | Geographic identifiers and metadata |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | ERA5 | Historical weather |
| [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api) | CAMS Europe | Historical air quality |

Environmental data represents modeled, gridded datasets and must not be interpreted as direct measurements from individual monitoring stations.

Source availability, usage restrictions, attribution requirements, and data limitations will be documented during implementation.

## Technology Stack

| Category | Technology |
|---|---|
| Programming language | Python 3.12 |
| Dependency management | uv |
| API communication | Requests |
| Retry management | Tenacity |
| Configuration and validation | Pydantic, PyYAML |
| Data processing | pandas, PyArrow |
| Cloud data warehouse | Snowflake |
| Data transformation | dbt |
| Workflow orchestration | Apache Airflow |
| Visualization | Streamlit, Plotly |
| Containerization | Docker, Docker Compose |
| Automated testing | pytest |
| Code quality | Ruff, mypy |
| Version control | Git, GitHub |
| Continuous integration | GitHub Actions |
| Future streaming extension | Apache Kafka |
| Future forecasting extension | Machine Learning |

Technologies beyond the initial Python environment represent planned project components.

## Planned System Architecture

```mermaid
flowchart TD
    A[TurkiyeAPI] --> D[Python Ingestion]
    B[Open-Meteo ERA5] --> D
    C[Open-Meteo CAMS Europe] --> D

    D --> E[Validation and Metadata]
    E --> F[Local Raw JSON Storage]
    F --> G[Snowflake Internal Stages]
    G --> H[Bronze Layer]
    H --> I[dbt Silver Layer]
    I --> J[dbt Gold Layer]

    J --> K[Streamlit and Plotly]
    J --> L[Local Recovery Snapshots]

    M[Apache Airflow] -. Orchestration .-> D
    M -. Orchestration .-> G
    M -. Orchestration .-> I
    M -. Orchestration .-> J

    N[GitHub Actions] -. Testing and CI .-> D
```

## Architecture Principles

The pipeline follows an ELT-oriented architecture with an emphasis on:

- Modularity and loose coupling.
- Configuration-driven processing.
- Incremental data integration.
- Idempotent execution.
- Resumable ingestion.
- Data quality and integrity.
- Source provenance and traceability.
- Controlled resource consumption.
- Reproducibility and maintainability.

Original source responses are preserved before analytical transformations are performed.

## Progressive Dataset Expansion

The pipeline is designed to accommodate three independent expansion strategies.

### Historical Expansion

Extend the initial historical coverage backward to 2015, subject to actual source availability.

### Geographic Expansion

Gradually introduce the remaining 46 provinces, ultimately supporting all 81 provincial centers of Türkiye.

### Incremental Expansion

Extend weather coverage through scheduled weekly ingestion and recovery of missed intervals.

New data must be integrated into existing storage, warehouse models, and analytical outputs without unnecessarily downloading or rebuilding previously processed datasets.

## Repository Structure

```text
weather_analysis_pipeline/
├── .github/
│   └── workflows/
├── airflow/
├── app/
├── config/
├── data/
├── dbt/
├── docs/
├── notebooks/
├── src/
├── tests/
├── .env.example
├── .gitignore
├── .python-version
├── pyproject.toml
├── uv.lock
└── README.md
```

| Directory | Responsibility |
|---|---|
| `src/` | Reusable Python pipeline components |
| `config/` | Non-secret pipeline configurations |
| `data/` | Local raw datasets and ingestion artifacts |
| `tests/` | Automated unit and integration tests |
| `notebooks/` | Exploratory analysis and experiments |
| `docs/` | Technical documentation |
| `dbt/` | Data transformation and dimensional modeling |
| `airflow/` | Workflow orchestration |
| `app/` | Analytical dashboard |
| `.github/workflows/` | Continuous integration workflows |

Raw datasets, virtual environments, credentials, and generated operational artifacts are excluded from version control.

## Development Environment

The project uses Python 3.12 with uv-managed dependencies.

### Prerequisites

- Git
- uv
- A compatible operating system
- Docker for later orchestration components
- Snowflake account for warehouse operations

### Clone the Repository

```bash
git clone https://github.com/vasif-asadov1/data_engine_weather_pipeline.git

cd data_engine_weather_pipeline
```

### Install Python and Synchronize Dependencies

```bash
uv python install 3.12

uv sync --locked
```

### Verify the Environment

```bash
uv run --locked python --version

uv lock --check

uv pip check
```

### Activate the Environment

For Bash or Zsh:

```bash
source .venv/bin/activate
```

For Fish:

```fish
source .venv/bin/activate.fish
```

Environment activation is optional when executing commands through `uv run`.

## Dependency Management

Project dependencies are maintained using:

- `pyproject.toml`
- `uv.lock`
- `.python-version`

Install additional runtime dependencies:

```bash
uv add package-name
```

Install development dependencies:

```bash
uv add --dev package-name
```

Dependency changes should be committed together with the updated lockfile.

## Security and Configuration

Sensitive credentials must never be committed to version control.

The repository provides `.env.example` as a configuration template. Actual environment variables and credentials will be configured locally when required.

## Implementation Roadmap

- [ ] Development environment and repository initialization
- [ ] Geographic reference ingestion and validation
- [ ] Initial provincial selection
- [ ] Modular ingestion infrastructure
- [ ] Historical weather ingestion
- [ ] Historical air-quality ingestion
- [ ] Snowflake staging and Bronze loading
- [ ] dbt Silver and Gold transformations
- [ ] Data quality testing
- [ ] Apache Airflow orchestration
- [ ] Gold recovery snapshots
- [ ] Streamlit analytical dashboard
- [ ] Historical and geographic expansion testing
- [ ] Continuous integration and documentation
- [ ] Independent Kafka and machine learning extension

## Future Extensions

After completing and validating the main pipeline, an independent event-driven forecasting extension will be developed using Apache Kafka and machine learning.

The extension will maintain its own forecasting dataset and prediction workflow.

## Documentation

Detailed architectural decisions, data dictionaries, operational procedures, validation results, and recovery strategies will be added under `docs/` throughout development.

## License and Data Attribution

Project licensing and source-specific data attribution will be finalized before public dataset distribution.

Third-party datasets remain subject to their respective provider terms and licenses.