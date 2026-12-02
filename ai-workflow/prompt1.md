# Data Acquisition, Validation and Local Raw Storage

## Türkiye Weather & Air Quality Data Engineering Pipeline

**Implementation phase:** Historical data acquisition and local raw storage  
**Project status:** Development environment and repository initialization completed  
**Architecture status:** Geographic scope, temporal scope, storage architecture, and retrieval strategy approved

---

## 1. Role, objective, and working relationship

You are my professional data engineering mentor. Continue our Türkiye Weather & Air Quality Data Engineering Pipeline project according to the finalized requirements in this document.

The objective of this implementation phase is to develop a reliable, modular, extensible, configuration-driven, resumable, and idempotent data acquisition pipeline for historical weather and air-quality data.

This phase must establish the foundation for subsequent Snowflake ingestion, dbt transformations, Apache Airflow orchestration, and Streamlit visualization.

I am developing this project as a professional data engineering portfolio project for junior data engineer positions. I must understand every important architectural decision, implementation detail, technical concept, trade-off, failure scenario, and recovery procedure sufficiently well to explain them during technical interviews.

Do not simply generate a complete codebase for me to copy without understanding it.

### 1.1. Mandatory mentoring and execution rules

1. Work slowly, professionally, and systematically.
2. Implement one small component at a time.
3. Explain the purpose and responsibilities of each component before writing its code.
4. Explain important imports, classes, functions, methods, parameters, type annotations, SQL statements, configuration fields, and terminal commands.
5. Define unfamiliar technical terminology before using it extensively.
6. Provide only the commands and code required for the current implementation step.
7. Wait for my execution results before continuing.
8. Verify my actual results rather than assuming successful execution.
9. Do not implement multiple phases simultaneously.
10. Do not execute project code, install packages, retrieve environmental datasets, or modify my local environment yourself.
11. I will execute all project commands and scripts on my computer and share the results.
12. Documentation research and verification of official technical specifications are permitted.
13. Do not reopen approved architectural decisions unless a concrete technical incompatibility is identified.
14. Clearly distinguish approved requirements, implementation proposals, theoretical expectations, and verified results.
15. Prioritize readability, maintainability, reliability, reproducibility, and resource efficiency over unnecessary complexity.
16. Avoid excessive abstraction, unnecessary design patterns, and prematurely introducing additional technologies.
17. Do not hardcode geographic coverage, date ranges, API limits, or other configurable operational parameters into reusable pipeline logic.
18. Never claim that data was retrieved, tests passed, or a component was implemented without evidence from my execution results.
19. Preserve original source data during ingestion. Analytical transformations belong in downstream processing layers.
20. Follow the approved project architecture throughout this implementation phase.

---

## 2. Current development environment and verified project state

### 2.1. System environment

My current development environment is:

| Component | Specification |
|---|---|
| Operating system | CachyOS Linux |
| Distribution family | Arch Linux |
| Desktop environment | GNOME |
| Default shell | Fish |
| Code editor | Visual Studio Code |
| CPU | AMD Ryzen 5 5625U (6 cores / 12 threads) |
| RAM | 8 GB (7.10 GiB available to OS) |
| Storage | 512 GB SSD (467.89 GiB filesystem capacity) |
| Integrated GPU | 	AMD Radeon Graphics (Barcelo) |
| Discrete GPU | None |
| System Python | Python 3.14.10 |
| Project Python | Python 3.12.16 |
| Environment manager | uv |
| Verified uv version | 0.13.10 |
| Version control | Git and GitHub |

All terminal commands must be compatible with Fish shell and CachyOS unless explicitly identified otherwise.

Do not use Bash-specific syntax in Fish commands without explaining the distinction.

### 2.2. Local project directory

The project root is:

```text
/home/vasif/Projects/weather_analysis_pipeline
```

The dedicated uv-managed virtual environment is:

```text
/home/vasif/Projects/weather_analysis_pipeline/.venv
```

The project Python executable is:

```text
/home/vasif/Projects/weather_analysis_pipeline/.venv/bin/python
```

The virtual environment can be activated using:

```fish
source .venv/bin/activate.fish
```

Project commands can also be executed through `uv run --locked` without manually activating the environment.

### 2.3. GitHub repository

The correct remote repository is:

https://github.com/vasif-asadov1/data_engineer_weather_pipeline

SSH remote:

```text
git@github.com:vasif-asadov1/data_engineer_weather_pipeline.git
```

The local Git repository has been initialized and the initial project infrastructure has been pushed successfully.

Do not reinitialize the repository or recreate the remote.

Preserve existing files and inspect the current working tree before modifying existing components.

### 2.4. Dependency management

Use uv exclusively as the primary project dependency manager.

The following files already exist:

- `pyproject.toml`
- `uv.lock`
- `.python-version`

The project Python constraint is:

```toml
requires-python = ">=3.12,<3.13"
```

Do not change or downgrade the operating system's Python installation.

Do not install packages globally.

Do not manually recreate the existing virtual environment.

Use `uv add` or `uv add --dev` only when a genuinely necessary dependency is identified.

### 2.5. Installed runtime dependencies

The following direct runtime dependencies have already been installed and verified:

| Package | Purpose |
|---|---|
| `requests` | HTTP communication |
| `tenacity` | Retry management |
| `pydantic` | Structured validation |
| `pydantic-settings` | Application configuration |
| `python-dotenv` | Environment variable management |
| `pyyaml` | YAML configuration |
| `pandas` | Tabular data processing |
| `pyarrow` | Columnar data and Parquet support |
| `rich` | Terminal reporting and progress visualization |

### 2.6. Installed development dependencies

| Package | Purpose |
|---|---|
| `pytest` | Automated testing |
| `pytest-cov` | Test coverage |
| `pytest-mock` | Mocking |
| `responses` | HTTP request mocking |
| `ruff` | Linting and formatting |
| `mypy` | Static type checking |
| `ipykernel` | Notebook integration |

The environment was verified using:

- Python interpreter inspection.
- Virtual environment isolation checks.
- Essential package imports.
- `uv pip check`.
- `uv lock --check`.

All essential imports succeeded, and installed dependencies were reported as compatible.

Use Python standard-library modules where appropriate, including `pathlib`, `datetime`, `json`, `sqlite3`, `hashlib`, `logging`, `time`, and `random`.

SQLite does not require an additional database server or Python dependency.

Do not introduce asynchronous HTTP clients, Redis, Spark, multiprocessing, multithreading, or additional database services at this stage.

### 2.7. Existing repository structure

The initial project infrastructure already contains:

```text
weather_analysis_pipeline/
├── .github/
│   └── workflows/
├── .venv/
├── airflow/
├── ai-workflow/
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
├── prompt.md
├── pyproject.toml
├── README.md
└── uv.lock
```

Empty project directories contain `.gitkeep` placeholders where appropriate.

Inspect the actual current structure before creating additional files.

Do not create unnecessary directories or modify unrelated components.

---

## 3. Implementation scope

This phase covers:

1. Configuration management.
2. Geographic reference retrieval and validation.
3. Approved province selection.
4. Historical interval planning.
5. Weighted API quota management.
6. Request scheduling.
7. Reusable HTTP communication.
8. Error handling and bounded retries.
9. Environmental response validation.
10. Original JSON storage.
11. SQLite ingestion metadata and checkpoints.
12. Historical weather retrieval.
13. Historical air-quality retrieval.
14. Resumable execution and failure recovery.
15. Automated unit and controlled integration testing.
16. Final ingestion coverage and integrity reporting.
17. Documentation and Git commits.

The following components remain outside the implementation scope of this phase:

- Snowflake warehouse configuration.
- Snowflake internal stages.
- Bronze table loading.
- dbt transformations.
- Silver and Gold models.
- Airflow deployment and DAG implementation.
- Streamlit dashboards.
- Gold snapshot exports.
- Kafka streaming.
- Machine learning.

Nevertheless, the ingestion architecture must remain compatible with these future components.

---

## 4. Geographic scope — FINALIZED

### 4.1. Geographic reference source

Use TürkiyeAPI v2 as the geographic reference source:

```text
https://api.turkiyeapi.dev/v2/datasets/provinces.json
```

Retrieve and preserve the complete original geographic reference response containing all 81 provinces.

The environmental ingestion scope will initially contain only the approved 35 provincial centers.

Previously executed checks identified:

- 81 province records.
- 81 unique province identifiers.
- 81 unique province names.
- Seven geographic regions.
- Available geographic coordinates.

Revalidate these properties using the actual retrieved response.

Do not assume that the current API response is identical to previous samples.

### 4.2. Approved initial province selection

The following 35 provinces have been explicitly approved.

Do not replace or add provinces without approval.

#### Marmara — 5 provinces

| Province | Expected province ID |
|---|---:|
| İstanbul | 34 |
| Bursa | 16 |
| Kocaeli | 41 |
| Tekirdağ | 59 |
| Çanakkale | 17 |

#### Ege — 5 provinces

| Province | Expected province ID |
|---|---:|
| İzmir | 35 |
| Manisa | 45 |
| Aydın | 9 |
| Muğla | 48 |
| Denizli | 20 |

#### Akdeniz — 5 provinces

| Province | Expected province ID |
|---|---:|
| Antalya | 7 |
| Adana | 1 |
| Mersin | 33 |
| Hatay | 31 |
| Kahramanmaraş | 46 |

#### İç Anadolu — 5 provinces

| Province | Expected province ID |
|---|---:|
| Ankara | 6 |
| Konya | 42 |
| Kayseri | 38 |
| Eskişehir | 26 |
| Sivas | 58 |

#### Karadeniz — 5 provinces

| Province | Expected province ID |
|---|---:|
| Samsun | 55 |
| Trabzon | 61 |
| Rize | 53 |
| Zonguldak | 67 |
| Tokat | 60 |

#### Doğu Anadolu — 5 provinces

| Province | Expected province ID |
|---|---:|
| Erzurum | 25 |
| Van | 65 |
| Malatya | 44 |
| Elazığ | 23 |
| Kars | 36 |

#### Güneydoğu Anadolu — 5 provinces

| Province | Expected province ID |
|---|---:|
| Gaziantep | 27 |
| Şanlıurfa | 63 |
| Diyarbakır | 21 |
| Mardin | 47 |
| Batman | 72 |

Verify the expected identifiers and region assignments against the retrieved TürkiyeAPI response.

The actual reference dataset remains the authoritative source for geographic identifiers and coordinates.

### 4.3. Geographic reference attributes

Investigate the availability and meaning of:

- Province identifier.
- Province name.
- Geographic region.
- Latitude.
- Longitude.
- Population.
- Population reference year.
- Elevation.
- Province area.
- Postal code.
- Country name.
- Time zone.

Do not invent missing attributes.

Population and area must not incorrectly be presented as city-center-specific characteristics.

Verify whether API coordinates represent provincial centers, centroids, or another geographic reference point.

The environmental data represents conditions associated with the requested coordinates and returned model grid, not complete spatial coverage of each province.

### 4.4. Geographic linkage

Use the stable `province_id` as the geographic linkage key throughout the project.

Do not use province names or floating-point coordinates as the primary joining mechanism.

Preserve:

- Requested province identifier.
- Requested latitude and longitude.
- Returned model-grid latitude and longitude.
- Source-specific location metadata.

Different environmental models may return different grid coordinates for the same requested location.

Do not assume that the returned coordinates must exactly match the requested coordinates.

### 4.5. Future geographic expansion

The initial 35 provinces represent the first implementation milestone.

The pipeline must support the gradual addition of the remaining 46 provinces without modifying the core ingestion architecture.

The complete 81-province reference dataset will be available from the beginning.

Selected provinces must be defined through external configuration.

Adding a province should primarily require updating the configuration and executing an appropriate historical backfill.

The initial rule of five provinces per region applies to the initial selection, not to every future configuration. Future expansion must not fail validation merely because a region contains more than five active provinces.

---

## 5. Temporal scope — FINALIZED

### 5.1. Initial historical interval

Both environmental sources will use the same initial historical date range:

```text
START_DATE = 2018-01-01
END_DATE   = 2026-10-25
```

Both dates are inclusive.

| Property | Specification |
|---|---|
| Initial start date | 2018-01-01 |
| Initial end date | 2026-10-25 |
| Temporal resolution | Hourly |
| Source time zone | UTC |
| First expected timestamp | 2018-01-01T00:00 |
| Final expected timestamp | 2026-10-25T23:00 |
| Preferred retrieval interval | Calendar year |
| Final historical year | Partial year |

Do not automatically extend the initial historical backfill to the current date.

Verify that the requested date range is actually available for both sources.

### 5.2. Expected calendar-year intervals

| Year | Start date | End date | Days | Expected hourly timestamps |
|---|---|---|---:|---:|
| 2018 | 2018-01-01 | 2018-12-31 | 365 | 8,760 |
| 2019 | 2019-01-01 | 2019-12-31 | 365 | 8,760 |
| 2020 | 2020-01-01 | 2020-12-31 | 366 | 8,784 |
| 2021 | 2021-01-01 | 2021-12-31 | 365 | 8,760 |
| 2022 | 2022-01-01 | 2022-12-31 | 365 | 8,760 |
| 2023 | 2023-01-01 | 2023-12-31 | 365 | 8,760 |
| 2024 | 2024-01-01 | 2024-12-31 | 366 | 8,784 |
| 2025 | 2025-01-01 | 2025-12-31 | 365 | 8,760 |
| 2026 | 2026-01-01 | 2026-10-25 | 298 | 7,152 |
| Total | | | 3,220 | 77,280 |

Generate these intervals programmatically from configuration.

Do not hardcode the above table into ingestion logic.

The date-range planner must correctly handle:

- Leap years.
- Partial years.
- Inclusive date boundaries.
- Single-day intervals.
- Invalid date ranges.
- Historical backfills.
- Weekly intervals.
- Missing subintervals.
- Overlapping requested intervals.

### 5.3. Theoretical initial dataset size

Assuming complete hourly timestamp coverage:

| Metric | Expected amount |
|---|---:|
| Selected provinces | 35 |
| Historical days | 3,220 |
| Hourly timestamps per province | 77,280 |
| Weather records | 2,704,800 |
| Air-quality records | 2,704,800 |
| Combined hourly records | 5,409,600 |
| Weather measurement variables | 14 |
| Air-quality measurement variables | 8 |
| Weather measurement values | 37,867,200 |
| Air-quality measurement values | 21,638,400 |
| Combined environmental values | 59,505,600 |
| Expected annual weather JSON files | 315 |
| Expected annual air-quality JSON files | 315 |
| Total expected environmental JSON files | 630 |

Environmental value counts include potentially null values.

These are theoretical expectations, not verified ingestion results.

Fallback batches, unavailable source periods, validation failures, and pilot requests may change the actual file count.

### 5.4. Future historical expansion

After completing the initial project, we will gradually extend historical coverage backward.

The first intended historical expansion is:

```text
2015-01-01 through 2017-12-31
```

This expansion applies to existing provinces and both environmental sources, subject to actual source availability.

New provinces may receive their own independently configured historical intervals.

The system must support different coverage ranges for different provinces and sources.

Do not assume that every province always has identical temporal coverage.

### 5.5. Future forward expansion

The future Airflow workflow will retrieve newly eligible weekly weather data after the initial historical cutoff.

The first uncovered date following the initial archive is:

```text
2026-10-26
```

Actual forward ingestion must respect ERA5 publication delays and existing coverage.

Air-quality weekly updates are not included in the initial scheduled workflow.

The ingestion infrastructure developed during this phase must be reusable for that future workflow.

Do not implement Airflow yet.

### 5.6. Time-zone strategy

The approved temporal strategy is:

| Layer | Time-zone policy |
|---|---|
| Raw storage | Original UTC timestamps |
| Bronze | Original UTC timestamps and metadata |
| Silver | Standardized UTC timestamps |
| Gold daily summaries | Europe/Istanbul calendar days |
| Dashboard | Türkiye-local time where appropriate |

During this phase, preserve original UTC timestamps.

Do not convert source timestamps during raw ingestion.

Future local-time conversion must use the IANA time zone `Europe/Istanbul`, rather than assuming a constant UTC+3 offset throughout all historical years.

Gold completeness checks must account for potentially incomplete local calendar days at dataset boundaries.

---

## 6. Historical weather source — FINALIZED

### 6.1. API endpoint and model

Use the Open-Meteo Historical Weather API:

```text
https://archive-api.open-meteo.com/v1/archive
```

Explicitly select:

```text
models=era5
timezone=UTC
```

Do not silently substitute ERA5-Land, ECMWF IFS, or another weather model.

Use the approved provincial-center coordinates from TürkiyeAPI.

### 6.2. Approved weather variables

Retrieve exactly the following 14 hourly fields:

| No. | Exact API field | Meaning | Typical source unit |
|---:|---|---|---|
| 1 | `temperature_2m` | Air temperature at two meters | °C |
| 2 | `relative_humidity_2m` | Relative humidity | % |
| 3 | `dew_point_2m` | Dew-point temperature | °C |
| 4 | `rain` | Rain amount | mm |
| 5 | `precipitation` | Total precipitation | mm |
| 6 | `snowfall` | Snowfall amount | cm |
| 7 | `wind_speed_10m` | Wind speed at ten meters | km/h |
| 8 | `wind_direction_10m` | Wind direction | Degrees |
| 9 | `pressure_msl` | Mean sea-level pressure | hPa |
| 10 | `surface_pressure` | Surface pressure | hPa |
| 11 | `cloud_cover` | Cloud coverage | % |
| 12 | `shortwave_radiation` | Shortwave solar radiation | W/m² |
| 13 | `sunshine_duration` | Sunshine duration | Seconds |
| 14 | `weather_code` | Weather condition code | WMO code |

The actual `hourly_units` returned by the source must be preserved and validated.

The units in this table describe expected or typical API defaults, not permission to overwrite the source-reported units.

Do not introduce additional weather variables without approval.

Use the exact API field names.

### 6.3. Weather source limitations

ERA5 is a modeled reanalysis dataset.

It does not represent direct physical measurements at each requested provincial center.

Document:

- Source model.
- Spatial resolution.
- Temporal resolution.
- Historical availability.
- Publication delay.
- Returned model-grid coordinates.
- Measurement semantics.
- Data licensing and attribution.

Verify current official documentation where necessary.

### 6.4. Previously verified weather evidence

A previously executed Ankara ERA5 request for the full calendar year 2015 returned:

- 8,760 hourly timestamps.
- All 14 approved weather fields.
- 8,760 non-null values for every requested field.
- Matching timestamp and measurement-array lengths.
- Approximately 0.70 MB of JSON.
- Requested coordinates approximately 39.9334, 32.8597.
- Returned model-grid coordinates 40.0, 32.75.

This demonstrates one successful annual request.

It does not establish complete coverage for every selected province or historical year.

---

## 7. Historical air-quality source — FINALIZED

### 7.1. API endpoint and model domain

Use the Open-Meteo Air Quality API:

```text
https://air-quality-api.open-meteo.com/v1/air-quality
```

Explicitly select:

```text
domains=cams_europe
timezone=UTC
```

Do not automatically substitute `cams_global`.

Do not introduce direct Copernicus GRIB or NetCDF downloads.

### 7.2. Approved air-quality variables

Retrieve exactly the following eight hourly fields:

| No. | Exact API field | Pollutant | Expected unit |
|---:|---|---|---|
| 1 | `pm2_5` | PM2.5 particulate matter | µg/m³ |
| 2 | `pm10` | PM10 particulate matter | µg/m³ |
| 3 | `nitrogen_monoxide` | NO | µg/m³ |
| 4 | `nitrogen_dioxide` | NO₂ | µg/m³ |
| 5 | `ammonia` | NH₃ | µg/m³ |
| 6 | `ozone` | O₃ | µg/m³ |
| 7 | `sulphur_dioxide` | SO₂ | µg/m³ |
| 8 | `carbon_monoxide` | CO | µg/m³ |

Preserve the actual source-reported units.

Do not add PM1, AQI, or additional pollutant variables without approval.

### 7.3. Air-quality source limitations

CAMS Europe represents modeled, gridded pollutant concentrations.

It is not a collection of direct physical measurements from monitoring stations.

Verify:

- Geographic coverage for all selected provinces.
- Historical data availability.
- Spatial resolution.
- Temporal resolution.
- Pollutant availability.
- Relevant historical source-product transitions.
- Data licensing and attribution.

Explicitly selecting `cams_europe` does not necessarily establish that all historical periods originate from one scientifically homogeneous reanalysis product.

Investigate relevant differences between historical reanalysis and archived modeled forecast products.

Preserve available source provenance and document limitations.

Do not silently substitute another domain or model if CAMS Europe does not provide the requested data.

### 7.4. Previously verified air-quality evidence

Previous Ankara sample requests returned the following pollutant availability:

| Sample period | Available fields | Entirely null fields |
|---|---|---|
| January 15–16, 2015 | PM2.5, PM10, NO₂, O₃ | NO, NH₃, SO₂, CO |
| January 15–16, 2016 | PM2.5, PM10, NO₂, O₃, SO₂, CO | NO, NH₃ |
| May 15–16, 2016 | PM2.5, PM10, NO₂, O₃, SO₂, CO | NO, NH₃ |
| January 15–16, 2018 | All eight | None |
| January 15–16, 2022 | All eight | None |

A previous full-year Ankara 2015 request returned:

- 8,760 hourly timestamps.
- All eight pollutant arrays.
- Matching array lengths.
- Four entirely null pollutant fields.
- Approximately 0.49 MB of JSON.
- Returned model-grid coordinates approximately 39.9, 32.9.

These observations do not establish nationwide or complete annual pollutant availability.

### 7.5. Missing-value policy

Missing values are legitimate source observations and must remain missing.

Do not:

- Replace null values with zero.
- Fill missing values using interpolation.
- Apply forward or backward filling.
- Remove missing observations from raw responses.
- Fabricate unavailable pollutant measurements.
- Infer missingness solely from calendar years.
- Calculate unsupported AQI values.

A response may be structurally valid even when some measurement arrays contain missing values.

Report actual non-null counts and completeness for every measurement field.

Distinguish structural response validity from analytical completeness.

---

## 8. Local raw storage architecture — FINALIZED

### 8.1. Storage format

Store original, uncompressed API JSON responses.

Do not convert raw environmental data into CSV, Parquet, flattened JSON, or another analytical representation during retrieval.

Preserve the original decoded JSON response bytes.

HTTP transport compression may be used automatically by the HTTP client, but locally stored raw files must remain uncompressed JSON.

Do not reserialize the JSON merely to improve indentation, add metadata, or reorganize fields.

Parsing the response for validation is permitted. The validated raw file must preserve the original source response.

### 8.2. Approved storage hierarchy

The finalized environmental storage hierarchy is:

```text
data source → province identifier → requested temporal interval
```

Do not create separate `era5/` or `cams_europe/` directories.

Store environmental files directly under the relevant `weather/` or `air_quality/` province directories.

The approved structure is:

```text
data/
├── .gitkeep
│
├── raw/
│   ├── reference/
│   │   └── turkiyeapi/
│   │       └── provinces.json
│   │
│   ├── weather/
│   │   ├── province_id=6/
│   │   │   ├── 2018-01-01_2018-12-31.json
│   │   │   ├── 2019-01-01_2019-12-31.json
│   │   │   ├── 2020-01-01_2020-12-31.json
│   │   │   ├── ...
│   │   │   └── 2026-01-01_2026-10-25.json
│   │   │
│   │   ├── province_id=34/
│   │   │   └── ...
│   │   │
│   │   └── ...
│   │
│   └── air_quality/
│       ├── province_id=6/
│       │   ├── 2018-01-01_2018-12-31.json
│       │   ├── 2019-01-01_2019-12-31.json
│       │   ├── ...
│       │   └── 2026-01-01_2026-10-25.json
│       │
│       ├── province_id=34/
│       │   └── ...
│       │
│       └── ...
│
├── manifests/
│   └── ingestion.sqlite3
│
└── exports/
    └── gold/
```

The `exports/gold/` directory belongs to a later implementation phase.

Do not create it prematurely unless there is a concrete reason.

Likewise, do not create `load_ready/` or forecasting directories until their corresponding components are required.

### 8.3. File naming convention

Every environmental raw file must use the following naming convention:

```text
YYYY-MM-DD_YYYY-MM-DD.json
```

Both dates represent inclusive requested interval boundaries.

Examples:

| Retrieval type | Filename |
|---|---|
| Complete year | `2018-01-01_2018-12-31.json` |
| Leap year | `2020-01-01_2020-12-31.json` |
| Partial historical year | `2026-01-01_2026-10-25.json` |
| Weekly update | `2026-10-26_2026-11-01.json` |
| Monthly fallback | `2018-01-01_2018-01-31.json` |
| Historical backfill | `2015-01-01_2015-12-31.json` |

The naming convention must remain consistent across sources and provinces.

Province directories use integer identifiers without unnecessary leading zeros, such as:

```text
province_id=1
province_id=6
province_id=34
```

### 8.4. Model provenance

Although model-specific directories are not used, model information must be preserved in:

- Source configuration.
- Request parameters.
- SQLite ingestion metadata.
- Source provenance records.

The approved source-model relationships are:

| Source directory | Model |
|---|---|
| `weather/` | ERA5 |
| `air_quality/` | CAMS Europe |

If additional models are introduced later, define a collision-safe storage policy before retrieving them.

Never overwrite an existing raw file with data from a different model.

### 8.5. Raw preservation rules

Do not perform the following operations during raw ingestion:

- Hourly-to-daily aggregation.
- Unit conversion.
- Timestamp conversion.
- Duplicate removal from the original response.
- Missing-value imputation.
- Feature engineering.
- Measurement normalization.
- Analytical filtering.
- Restructuring measurement arrays.
- Inserting application metadata into the original JSON.

Store application-generated metadata separately in SQLite.

### 8.6. Storage expectations

Previous annual Ankara samples were approximately:

- Weather: 0.70 MB per annual file.
- Air quality: 0.49 MB per annual file.

Using these samples, an illustrative initial storage estimate is approximately 375 MB for the environmental archive.

This is a rough planning estimate.

Actual storage requirements may vary with location, measurement precision, missingness, provider response changes, and partial-year intervals.

Measure and report actual storage usage during ingestion.

### 8.7. Persistence and version control

Raw files and operational metadata must:

- Remain accessible from the host filesystem.
- Survive application and Docker container restarts.
- Support future Docker bind mounts.
- Remain excluded from Git.
- Support integrity verification.
- Be protected against accidental overwriting.

The existing `.gitignore` should exclude all data directory contents except `data/.gitkeep`.

Verify this behavior before committing any ingestion code or configuration.

---

## 9. Configuration-driven architecture

### 9.1. General requirement

The initial 35-province selection and 2018–2026 historical period must be configuration values, not permanent architectural restrictions.

Reusable Python modules must not depend on a fixed number of provinces or historical years.

### 9.2. Approved configuration files

Use the following three non-secret configuration files:

```text
config/
├── provinces.yaml
├── sources.yaml
└── ingestion.yaml
```

### 9.3. Province configuration

`config/provinces.yaml` must define the approved active province identifiers.

Requirements:

- Validate identifiers against the reference dataset.
- Detect duplicate identifiers.
- Preserve the approved initial selection.
- Support adding or removing active provinces.
- Support future geographic expansion.
- Avoid duplicating coordinates manually when the reference dataset is authoritative.

Do not require changes to reusable ingestion modules when adding provinces.

### 9.4. Source configuration

`config/sources.yaml` must define relevant source-specific settings, including:

- Source identifier.
- API endpoint.
- Model or domain.
- Model-selection request parameter.
- Approved hourly measurement fields.
- Time-zone parameter.
- Expected unit information where appropriate.
- Enabled or disabled state.
- Relevant source-specific validation requirements.

Avoid scattering API endpoints or variable lists across unrelated modules.

### 9.5. Ingestion configuration

`config/ingestion.yaml` must define configurable operational settings, including:

- Initial historical start date.
- Initial historical end date.
- Source-specific interval overrides where required.
- Preferred retrieval granularity.
- Fallback granularity.
- Request pacing.
- Weighted quota budgets.
- Timeout settings.
- Retry settings.
- Storage paths.
- Execution mode.
- Logging configuration.

The exact YAML schema and field names should be discussed before implementation.

Validate configurations using Pydantic or an appropriately simple structured approach.

Do not place secrets into committed YAML files.

### 9.6. Path management

Use `pathlib` for filesystem paths.

Prefer project-relative configuration paths resolved reliably against the project root.

Avoid embedding my absolute home directory into reusable Python code.

The project should remain reproducible when cloned into another user's directory.

---

## 10. Modular ingestion architecture

### 10.1. Architectural principle

Design reusable components with clearly defined responsibilities.

The pipeline must support geographic and temporal expansion without requiring a rewrite of the core implementation.

The conceptual ingestion architecture is:

```text
YAML configuration
        |
        v
Configuration validation
        |
        v
Geographic reference
        |
        v
Date-range and ingestion planner
        |
        v
SQLite coverage and checkpoint checks
        |
        v
Weighted quota scheduler
        |
        v
Reusable HTTP client
        |
        v
Source-specific request construction
        |
        v
Response validation
        |
        v
Atomic raw JSON storage
        |
        v
SQLite manifest update
        |
        v
Coverage and integrity reporting
```

### 10.2. Component responsibilities

Separate the following logical responsibilities:

| Component | Responsibility |
|---|---|
| Configuration manager | Load and validate configuration |
| Reference manager | Retrieve and validate TürkiyeAPI data |
| Province selector | Resolve active province identifiers |
| Date-range planner | Generate valid temporal intervals |
| Ingestion planner | Generate source/province/interval jobs |
| Quota manager | Estimate and persist weighted API usage |
| Request scheduler | Control request timing and eligibility |
| HTTP client | Perform HTTP communication and retries |
| Weather source component | Construct ERA5 requests |
| Air-quality source component | Construct CAMS Europe requests |
| Response validator | Validate response structure and coverage |
| Raw storage manager | Safely preserve original JSON bytes |
| Manifest manager | Persist ingestion status and metadata |
| Ingestion runner | Coordinate the execution workflow |
| Reporting component | Summarize ingestion results |

These are logical responsibilities, not a requirement to create a separate Python file or class for every item.

Choose an appropriately simple module structure.

Do not build unnecessary abstractions or a custom framework.

### 10.3. Proposed Python package

Organize reusable Python modules under:

```text
src/weather_pipeline/
```

Use a regular Python package with an appropriate `__init__.py`.

Discuss and configure the correct import and packaging strategy for the existing uv-managed project before relying on imports.

Avoid fragile `sys.path` modifications in scripts or notebooks.

The exact module names should be proposed and approved progressively.

### 10.4. Separation from orchestration

The ingestion implementation must be callable independently of Apache Airflow.

Later, Airflow should invoke reusable pipeline functions or entry points rather than contain the entire ingestion implementation inside DAG files.

Do not implement or configure Airflow during this phase.

---

## 11. Data retrieval strategy — FINALIZED

### 11.1. Primary retrieval unit

Use the following primary retrieval strategy:

```text
One province
× One environmental source
× One calendar-year interval
× All approved variables for that source
```

Each successful HTTP response becomes one original raw JSON file.

For the partial final year, retrieve January 1 through October 25, 2026.

This strategy is selected because it provides a practical balance between:

- Retrieval speed.
- API request overhead.
- Response size.
- Raw-response preservation.
- Checkpoint granularity.
- Failure recovery.
- Local storage organization.
- Future expansion.
- Implementation simplicity.
- Provider-compliant resource usage.

### 11.2. Alternative strategies not selected

Do not use the following as the primary retrieval mechanism:

- One HTTP request per hour.
- One HTTP request per day.
- Monthly requests for the entire dataset.
- One request covering every historical year.
- Multi-location requests requiring response splitting.
- High-concurrency requests.
- Asynchronous bulk retrieval.

Multi-location requests may reduce HTTP connection overhead, but they do not inherently eliminate weighted quota consumption.

They also conflict with the approved requirement to store one original API response per province and temporal interval.

### 11.3. Fallback retrieval

If a calendar-year request cannot succeed because of a confirmed technical limitation, support smaller temporal intervals.

Possible fallback intervals include:

- Six-month periods.
- Monthly periods.
- Smaller periods when genuinely necessary.

Do not trigger immediate interval splitting merely because a request receives HTTP 429 or HTTP 403.

Quota restrictions must be respected rather than bypassed through smaller requests.

Record fallback parent-child relationships or equivalent coverage metadata.

A historical annual job may be considered covered by multiple validated child intervals when those intervals collectively cover the complete requested period.

Do not repeatedly request a failed annual interval when its coverage has already been successfully obtained through fallback batches.

### 11.4. Execution model

Use sequential retrieval with one active HTTP request at a time.

Do not introduce:

- Multithreading.
- Multiprocessing.
- AsyncIO-based concurrency.
- Multiple simultaneous ingestion processes.

The architecture may support carefully controlled concurrency in the future, but it is unnecessary for the initial implementation.

### 11.5. HTTP connection management

Use `requests.Session` for reusable HTTP communication.

Requirements:

- Connection reuse.
- Appropriate connection pooling.
- Explicit timeouts.
- Reliable session cleanup.
- Appropriate request headers.
- Bounded retries.
- Provider-compliant pacing.

Do not implement overlapping retry mechanisms that accidentally multiply the intended attempt count.

Use Tenacity where it provides clear benefits, but ensure all retry attempts remain subject to quota checks and scheduling.

---

## 12. Open-Meteo API limits and quota management

### 12.1. Official documentation

Use the following official references:

- https://open-meteo.com/en/pricing
- https://open-meteo.com/en/terms
- https://open-meteo.com/en/docs/historical-weather-api
- https://open-meteo.com/en/docs/air-quality-api

Our planning discussion identified the following published free-tier limits:

| Quota window | Published planning limit |
|---|---:|
| Per minute | 600 API calls |
| Per hour | 5,000 API calls |
| Per day | 10,000 API calls |
| Per month | 300,000 API calls |

The free endpoint is intended for eligible non-commercial usage.

Verify the current limits, applicable endpoint policies, attribution requirements, and terms before launching historical ingestion.

Do not assume that these limits will remain unchanged permanently.

Do not enable a paid subscription without my approval.

### 12.2. Weighted API calls

An HTTP request must not automatically be treated as one quota-counted API call.

Open-Meteo's published pricing approach accounts for requested data volume, including relevant factors such as variables, time ranges, models, and locations.

For preliminary planning, we previously used the following approximation for long historical requests:

```text
estimated_weight =
    number_of_locations
    × number_of_models
    × (number_of_variables / 10)
    × (number_of_days / 14)
```

This is a planning approximation, not an authoritative implementation formula.

Before implementing the quota estimator:

1. Verify the provider's current documented counting rules.
2. Inspect any relevant official implementation or documentation when available.
3. Account for minimum weights, rounding, time resolution, endpoint-specific rules, or other relevant adjustments.
4. Use conservative estimates when exact server-side accounting cannot be established.
5. Clearly document the estimator's limitations.

Do not claim that the local quota estimator precisely reproduces the provider's internal accounting unless this has been verified.

### 12.3. Preliminary quota estimates

Under our previously discussed planning approximation:

| Source | Primary HTTP requests | Estimated weighted calls |
|---|---:|---:|
| Weather | 315 | 11,270 |
| Air quality | 315 | 6,440 |
| Total | 630 | 17,710 |

These estimates exclude additional requests, retries, fallback batches, pilot requests outside the archive plan, and other usage.

They are not provider-confirmed usage measurements.

Update the estimates if the verified quota calculation differs.

### 12.4. Approved internal quota budgets

Use the following conservative initial internal budgets:

| Quota window | Internal budget |
|---|---:|
| Per minute | 300 weighted calls |
| Per hour | 3,000 weighted calls |
| Per day | 8,000 weighted calls |
| Per month | 240,000 weighted calls |

All budgets must be externally configurable.

These limits are deliberate engineering safety margins, not official provider-mandated values.

Use the stricter applicable limit if current official documentation specifies a lower allowance.

### 12.5. Request pacing

Use randomized request-start pacing between 8 and 12 seconds.

Requirements:

- The first eligible request does not require an artificial initial delay.
- Subsequent requests must respect the configured minimum pacing.
- Requests remain sequential.
- Quota eligibility must be checked before every actual network attempt.
- Retries must also respect pacing and quota restrictions.
- Do not send bursts after long inactivity or process restart.

Request pacing does not replace weighted quota accounting.

### 12.6. Persistent quota accounting

Track estimated quota consumption in SQLite.

Use a shared accounting mechanism across both Open-Meteo environmental APIs as a conservative policy.

Persist relevant information for each actual request attempt, including:

- Request attempt identifier.
- Source.
- Province identifier.
- Model.
- Requested interval.
- Estimated request weight.
- Attempt timestamp.
- Response status, when available.
- Attempt outcome.

Account for unsuccessful attempts conservatively because their exact provider-side quota treatment may not be known.

Record or reserve the estimated request cost before sending the actual network request so an interrupted process cannot simply forget its recent usage.

Restarting the ingestion program must not reset quota accounting.

Use conservative rolling-window checks unless a different reset policy is explicitly verified.

Track minute, hour, day, and monthly usage independently.

### 12.7. Quota exhaustion behavior

If the next request would exceed an internal budget:

- Do not send that request.
- Determine when it can become eligible under all relevant quota windows.
- Report the reason for deferral.
- Wait safely for short delays when appropriate.
- Stop gracefully for long delays when appropriate.
- Preserve remaining jobs as pending or deferred.
- Resume later without repeating validated work.

Do not assume that local midnight automatically resets the provider's quota.

Do not promise an exact completion time before actual response performance and provider accounting have been measured.

### 12.8. API usage safety

Do not use:

- IP rotation.
- VPN switching to evade quotas.
- Proxy rotation.
- Multiple accounts to circumvent restrictions.
- Aggressive retries.
- Parallel processes that bypass shared quota tracking.

Other devices or applications sharing the same public IP may consume provider quota outside our local accounting.

Consequently, the internal scheduler reduces rate-limit risk but cannot guarantee that HTTP 429 or access restrictions will never occur.

---

## 13. HTTP error handling and retry strategy

### 13.1. Approved timeout configuration

| Parameter | Initial value |
|---|---:|
| Connection timeout | 15 seconds |
| Read timeout | 120 seconds |

These parameters must remain configurable.

Explain the distinction between connection timeout and read timeout.

Do not incorrectly describe the read timeout as a guaranteed maximum total request duration.

### 13.2. Approved retry configuration

| Parameter | Initial value |
|---|---|
| Maximum attempts | 3 total, including the initial attempt |
| Initial retry delay | 15 seconds |
| Backoff strategy | Exponential backoff |
| Maximum ordinary backoff | 120 seconds |
| Random jitter | Enabled |

The provider's valid `Retry-After` instruction takes precedence over shorter ordinary retry delays.

### 13.3. HTTP response policy

| Response | Required behavior |
|---|---|
| HTTP 200 | Validate before publishing |
| HTTP 400 | Record failure; investigate request parameters |
| HTTP 401 | Stop and investigate authentication |
| HTTP 403 | Stop ingestion and investigate access restrictions |
| HTTP 404 | Investigate endpoint or resource availability |
| HTTP 429 | Stop or defer ingestion; respect provider instructions |
| HTTP 500 | Bounded retry if transient |
| HTTP 502 | Bounded retry |
| HTTP 503 | Bounded retry; respect `Retry-After` |
| HTTP 504 | Bounded retry |

Do not blindly retry all HTTP 4xx responses.

### 13.4. Network failure handling

Handle transient failures such as:

- Connection timeouts.
- Read timeouts.
- Temporary connection failures.
- Interrupted response transfers.

Use bounded retries.

Every actual retry must:

1. Pass through the quota manager.
2. Respect request pacing.
3. Be recorded in attempt metadata.
4. Respect the maximum total attempt count.

### 13.5. Invalid responses

Distinguish:

- HTTP-level failures.
- API-level error responses.
- Invalid JSON.
- Structurally invalid environmental responses.
- Valid responses containing legitimate missing values.
- Valid responses with insufficient analytical completeness.

Do not publish malformed or structurally invalid responses as successful raw files.

Retry invalid responses only when there is a reasonable basis to believe the failure is transient.

---

## 14. Environmental response validation

### 14.1. General validation requirements

Every weather and air-quality response must be validated before final publication.

Validation must inspect:

- HTTP status.
- API-level error messages.
- JSON parsing.
- Expected response structure.
- Geographic metadata.
- Time-zone metadata.
- Hourly timestamp array.
- Required measurement arrays.
- Measurement units.
- Requested interval coverage.
- Array-length consistency.
- Timestamp uniqueness.
- Timestamp ordering.
- Hourly continuity.
- Measurement completeness.

Preserve the original response bytes separately from parsed validation objects.

### 14.2. Timestamp validation

Verify that:

- The timestamp array exists.
- Timestamps are parseable.
- Timestamps are in chronological order.
- Duplicate timestamps are detected.
- Consecutive timestamps differ by one hour.
- The first timestamp matches the expected interval start.
- The last timestamp matches the expected interval end.
- The number of timestamps matches the requested inclusive UTC interval.

Calculate expected timestamp counts dynamically.

Examples:

- Ordinary year: 8,760 hours.
- Leap year: 8,784 hours.
- Seven-day interval: 168 hours.
- Single day: 24 hours.
- Partial 2026 initial interval: 7,152 hours.

Do not silently delete duplicate timestamps or fill missing timestamps in raw data.

If actual historical availability prevents complete timestamp coverage, report the precise missing intervals and do not mark the full requested interval as completely validated.

### 14.3. Measurement-array validation

Verify that:

- Every approved required field exists.
- Measurement fields have the expected array structure.
- Every measurement array has the same length as the timestamp array.
- Measurement values have compatible types.
- Missing values are represented appropriately.
- Source-reported units exist and are compatible with expectations.

Record unexpected additional fields without automatically treating them as approved analytical features.

### 14.4. Geographic validation

Validate requested coordinates before sending requests.

Inspect returned coordinates without expecting exact coordinate equality.

Returned model-grid coordinates must be:

- Present where required by the API.
- Numeric.
- Within valid latitude and longitude bounds.
- Recorded in ingestion metadata.

Report unexpectedly large requested-to-returned coordinate differences for investigation.

Do not silently replace requested coordinates with returned grid coordinates.

### 14.5. Completeness metrics

For each measurement field, record:

- Total number of expected observations.
- Actual array length.
- Non-null count.
- Null count.
- Non-null percentage.
- Whether the field is entirely null.

Distinguish a structurally valid response from a scientifically complete dataset.

Do not reject an otherwise valid historical air-quality response solely because a pollutant field contains null values.

### 14.6. Validation boundaries

Perform structural and integrity validation during this phase.

Do not perform analytical cleaning or feature engineering.

Suspicious values may be reported as quality flags, but original measurements must remain unchanged.

Detailed scientific transformations, range policies, daily completeness rules, and analytical rejection handling belong primarily to the future Silver and Gold processing layers.

---

## 15. SQLite ingestion manifests and operational metadata

### 15.1. Approved manifest technology

Use SQLite as the local operational metadata store.

Database path:

```text
data/manifests/ingestion.sqlite3
```

SQLite will be accessed through Python's standard-library `sqlite3` module.

No external database server is required.

SQLite is not replacing Snowflake.

It is used exclusively for ingestion metadata, operational status, quota accounting, checkpoints, and recovery.

### 15.2. Manifest responsibilities

The manifest must support:

- Ingestion planning.
- Batch identity.
- Request provenance.
- Persistent job status.
- Attempt history.
- File integrity.
- Coverage tracking.
- Missingness reporting.
- Quota accounting.
- Failure recovery.
- Safe reruns.
- Future loading reconciliation.

### 15.3. Logical ingestion identity

Track ingestion independently for each relevant combination of:

- Source.
- Model or domain.
- Province identifier.
- Requested start date.
- Requested end date.
- Request configuration identity where necessary.

Use stable identifiers and appropriate uniqueness constraints.

A repeated logical batch must not create uncontrolled duplicate manifest records.

Consider a deterministic request fingerprint for detecting incompatible changes to:

- Model selection.
- Requested variables.
- Requested coordinates.
- Time-zone settings.
- Other meaningful source request parameters.

Do not silently treat differently configured source responses as interchangeable.

Discuss the exact batch identity and database schema before implementation.

### 15.4. Required ingestion metadata

The manifest should record relevant fields, including:

| Field | Purpose |
|---|---|
| `batch_id` | Stable logical ingestion batch identifier |
| `source` | Weather or air quality |
| `model` | ERA5 or CAMS Europe |
| `province_id` | Geographic identifier |
| `province_name` | Human-readable reference |
| `requested_latitude` | Requested latitude |
| `requested_longitude` | Requested longitude |
| `returned_latitude` | Returned model-grid latitude |
| `returned_longitude` | Returned model-grid longitude |
| `start_date` | Requested start date |
| `end_date` | Requested end date |
| `request_parameters` | Source request provenance |
| `file_path` | Project-relative raw file path |
| `file_size_bytes` | Raw file size |
| `checksum` | SHA-256 integrity fingerprint |
| `expected_hours` | Expected timestamp count |
| `actual_hours` | Actual timestamp count |
| `retrieved_at` | Actual retrieval timestamp |
| `validation_status` | Structural validation outcome |
| `status` | Operational ingestion state |
| `attempt_count` | Number of actual request attempts |
| `error_message` | Relevant failure details |

Measurement completeness, response metadata, and attempt details may be stored in separate tables where appropriate.

Do not introduce excessive database normalization solely for theoretical elegance.

### 15.5. Conceptual metadata tables

A reasonable initial design may contain separate tables for:

- Ingestion batches.
- HTTP request attempts and estimated quota usage.
- Measurement completeness.

Additional tables should be introduced only when there is a practical need.

Propose and explain the final schema before creating the database.

### 15.6. Ingestion states

Support meaningful operational states such as:

- Pending.
- In progress.
- Validated.
- Failed.
- Deferred.
- Interrupted.
- Superseded by fallback coverage, where applicable.

Define precise state transitions before implementation.

A batch must not be marked successfully validated until its final raw file has been published and its integrity information is available.

Structural validation status and measurement completeness should remain distinguishable.

### 15.7. Database reliability

Use:

- Parameterized SQL.
- Appropriate constraints.
- Transactions.
- Explicit connection cleanup.
- Controlled writes.
- Clear error handling.
- Appropriate indexes where justified.

Explain the purpose of each SQLite table, constraint, transaction, and SQL statement.

Keep the design appropriate for sequential local ingestion.

Do not introduce distributed metadata infrastructure.

---

## 16. Safe raw file storage and integrity

### 16.1. Safe publication workflow

Use the following logical workflow:

1. Identify the expected final file path.
2. Check whether validated coverage already exists.
3. Check for unexpected existing files.
4. Retrieve the source response.
5. Preserve the original response bytes in a temporary file.
6. Parse and validate the temporary content.
7. Calculate the SHA-256 checksum.
8. Record relevant file metadata.
9. Publish the validated JSON through an atomic same-filesystem rename.
10. Update SQLite ingestion metadata.

Temporary files should use an appropriate naming convention, such as a `.part` suffix.

Temporary and final files must reside on the same filesystem when relying on atomic rename behavior.

### 16.2. Checksum policy

Use SHA-256 for file integrity verification.

Explain that the checksum detects changes to stored bytes but does not independently establish scientific correctness.

Record the checksum and file size in SQLite.

Verify them when reconciling existing files.

Do not calculate checksums from reformatted JSON when the intended integrity target is the original stored response.

### 16.3. Overwrite protection

Never silently overwrite a successfully validated historical raw file.

If a target file already exists:

- Inspect its manifest record.
- Verify its integrity.
- Confirm its source identity and requested interval.
- Skip retrieval when it already provides valid coverage.
- Reconcile inconsistent metadata.
- Investigate corrupted or incompatible files.

An atomic rename alone does not guarantee protection from overwriting an existing destination. Design the publication procedure to enforce the no-overwrite requirement.

Explicit source corrections or refreshes require a documented versioning or replacement policy.

Do not implement uncontrolled source revision handling.

### 16.4. Filesystem and manifest consistency

SQLite transactions cannot automatically make filesystem operations part of the same atomic transaction.

The application must reconcile inconsistencies that can arise when:

- A file exists but its manifest record is missing.
- A manifest record exists but the final file is missing.
- A checksum differs from the recorded checksum.
- A temporary file remains after interruption.
- A process stops before the manifest update.
- A manifest entry remains marked in progress after a crash.

A valid existing file should be recovered into the manifest when its provenance can be established reliably.

Do not blindly download or overwrite it.

If provenance cannot be established, report the ambiguity and use an explicit recovery procedure.

---

## 17. Resumability, idempotency, and dataset expansion

### 17.1. Resumability

The ingestion process must support interruption and later continuation.

Examples include:

- Internet interruption.
- System shutdown.
- Manual interruption.
- Provider rate limiting.
- Temporary source unavailability.
- Application failure.

After restarting, the pipeline must identify remaining work using persistent metadata and actual validated file coverage.

It must not restart the entire historical archive.

### 17.2. Idempotency

Repeated execution with the same configuration should not:

- Download successfully validated batches unnecessarily.
- Create duplicate logical ingestion jobs.
- Overwrite validated files.
- Produce duplicate operational identities.
- Corrupt previous ingestion results.

Distinguish logical batch identity from individual request attempts.

Multiple attempts may belong to one logical batch.

### 17.3. Coverage-aware planning

Do not use a single global maximum observation timestamp as the ingestion checkpoint.

Coverage must be tracked independently by source, model, province, and temporal interval.

The planner must account for:

- Exact interval matches.
- Already covered subintervals.
- Missing intervals.
- Partial coverage.
- Overlapping intervals.
- Validated fallback batches.
- New provinces.
- Older historical backfills.

If multiple validated files collectively cover a requested interval, the planner must recognize that coverage.

Do not unnecessarily re-download a full annual interval because its coverage is represented by several monthly or weekly files.

### 17.4. Geographic expansion

Adding additional provinces should require:

1. Updating the active province configuration.
2. Defining the desired historical interval.
3. Generating missing ingestion jobs.
4. Retrieving and validating newly required data.
5. Publishing the new files and updating metadata.

Existing province directories and validated files must remain unchanged.

### 17.5. Historical expansion

Adding historical data from 2015 through 2017 should require:

1. Defining the requested historical interval.
2. Selecting the relevant provinces and sources.
3. Identifying missing coverage.
4. Retrieving only newly required intervals.
5. Publishing and validating the additional files.

Do not require a full archive rebuild.

### 17.6. Future downstream integration

The ingestion metadata must support later identification of newly available source batches.

Future Snowflake and dbt processing must be able to recognize newly ingested historical data even when its observation timestamps are older than existing warehouse records.

Preserve actual retrieval timestamps and stable batch identities.

Do not implement downstream incremental logic during this phase.

---

## 18. Logging and operational reporting

### 18.1. Logging requirements

Implement professional, understandable logging using Python's standard logging facilities and Rich where useful.

Logs should identify relevant information such as:

- Execution start and end.
- Active source.
- Province identifier.
- Requested interval.
- Current batch.
- HTTP attempt.
- Response status.
- Request duration.
- Estimated quota usage.
- Remaining internal quota.
- Validation outcome.
- File publication outcome.
- Retry reason.
- Deferral reason.
- Error details.
- Recovery actions.

Do not log credentials or sensitive authentication information.

Avoid printing complete environmental JSON responses to the terminal.

Do not introduce unnecessary logging frameworks.

### 18.2. Progress reporting

Provide a readable progress summary showing relevant counts, including:

- Planned batches.
- Previously validated batches.
- Newly completed batches.
- Remaining batches.
- Failed batches.
- Deferred batches.
- Current source.
- Estimated quota usage.
- Downloaded data volume.

Do not display an exact remaining completion time unless sufficient measurements support a meaningful estimate.

Clearly identify any estimate as approximate.

### 18.3. Final execution summary

At the end of an ingestion session, report:

- Actual execution duration.
- Total attempted HTTP requests.
- Successful requests.
- Failed requests.
- Retry attempts.
- Estimated weighted quota consumption.
- Newly published files.
- Skipped validated files.
- Deferred jobs.
- Remaining coverage.
- Total downloaded bytes.

A gracefully deferred execution is not the same as a completely successful historical backfill.

---

## 19. Pilot testing before full retrieval

### 19.1. Purpose

Do not immediately launch the complete historical archive.

First perform controlled pilot testing to verify:

- API compatibility.
- Current historical availability.
- Geographic coverage.
- Annual request feasibility.
- Leap-year handling.
- Partial-year handling.
- Response sizes.
- Response times.
- Measurement completeness.
- Source metadata.
- Quota behavior.
- Safe storage and recovery.

### 19.2. Proposed pilot selection

Use representative cases such as:

| Province | Interval | Purpose |
|---|---|---|
| Ankara | Full year 2018 | Initial historical boundary |
| İstanbul | Full year 2020 | Leap-year handling |
| Van | Full year 2018 | Eastern geographic coverage |
| Hatay | Short historical interval | Southern geographic coverage |
| Tokat | 2026-01-01 through 2026-10-25 | Final partial year |

Execute controlled requests for both environmental sources.

The exact pilot execution order should be discussed before launching live requests.

Use only the minimum additional requests needed to resolve concrete technical uncertainties.

### 19.3. Pilot reuse

Successfully validated pilot files that correspond to required historical archive intervals must become part of the actual archive.

Do not download them again.

A shorter pilot interval should also be preserved with its actual interval and provenance. The planner must account for its coverage when constructing the remaining jobs, rather than blindly creating unnecessary overlapping downloads.

### 19.4. Pilot evaluation

Report actual:

- HTTP request duration.
- File size.
- Requested and returned coordinates.
- Expected and actual timestamp counts.
- Measurement-array lengths.
- Measurement units.
- Null and non-null counts.
- Validation results.
- Estimated weighted request consumption.
- Storage integrity results.

Do not begin the complete historical backfill until the pilot results have been reviewed and approved.

If the pilot identifies an actual technical incompatibility, explain it and propose a controlled adjustment.

---

## 20. Full historical ingestion execution

### 20.1. Approved execution sequence

After the shared infrastructure and pilot testing are complete, use the following sequence:

1. Retrieve and validate the complete TürkiyeAPI reference dataset.
2. Validate the approved 35-province configuration.
3. Generate the expected historical ingestion plan.
4. Reconcile existing raw files and SQLite metadata.
5. Execute approved pilot requests.
6. Review pilot validation results.
7. Retrieve remaining historical ERA5 weather data.
8. Produce the weather coverage and integrity report.
9. Retrieve remaining historical CAMS Europe air-quality data.
10. Produce the air-quality coverage and completeness report.
11. Perform final reconciliation.
12. Document actual results.

Weather ingestion should be completed before the full air-quality backfill.

Pilot testing may involve both sources before the full weather backfill.

### 20.2. Primary batch count

The initial archive is expected to contain:

- 315 primary weather batches.
- 315 primary air-quality batches.
- 630 primary environmental batches.

The actual number of HTTP requests and stored files may differ because of retries, fallback intervals, partial coverage, and pilot requests.

### 20.3. Quota-aware execution planning

Based on the previous illustrative weighted-call estimate of 17,710 and our internal daily budget of 8,000, the initial archive may require at least three daily budget allocations.

This is not a guaranteed duration or provider-confirmed quota estimate.

Do not attempt to complete the archive within one day by bypassing quota restrictions.

The ingestion program must be capable of stopping gracefully and resuming across multiple sessions or days.

### 20.4. Manual interruption

Support safe termination when I interrupt the ingestion process.

Handle interruption without:

- Publishing incomplete files.
- Losing previously validated files.
- Forgetting estimated quota usage.
- Corrupting manifest state.
- Restarting already completed work.

Explain the recovery process and demonstrate it through controlled testing.

---

## 21. Automated testing requirements

### 21.1. Testing principles

Implement meaningful tests progressively alongside each component.

Do not wait until the complete pipeline has been implemented before writing tests.

Use pytest and the existing development dependencies.

Use temporary directories and isolated test SQLite databases.

Do not allow routine unit tests to contact live APIs or modify actual raw datasets.

### 21.2. Configuration tests

Test:

- Valid configuration.
- Missing required settings.
- Invalid source names.
- Invalid dates.
- Invalid quota values.
- Invalid retry settings.
- Duplicate province identifiers.
- Unknown province identifiers.
- Future province additions.
- Different source-specific date ranges.

### 21.3. Geographic reference tests

Test:

- Valid reference response.
- Missing province identifiers.
- Duplicate identifiers.
- Invalid names.
- Invalid coordinates.
- Missing regional classifications.
- Unknown selected provinces.
- Initial 35-province selection.
- Expanded geographic configurations.

Do not hardcode the five-per-region initial selection as a permanent limitation.

### 21.4. Date-range planner tests

Test:

- Ordinary calendar years.
- Leap years.
- Partial years.
- Single-day intervals.
- Weekly intervals.
- Multi-year splitting.
- Invalid start and end dates.
- Historical expansion.
- Missing subintervals.
- Overlapping coverage.
- Fallback interval coverage.

### 21.5. Quota manager and scheduler tests

Test:

- Weighted request estimation.
- Minute budget.
- Hourly budget.
- Daily budget.
- Monthly budget.
- Simultaneous enforcement of quota windows.
- Persistent usage after restart.
- Request pacing.
- Retry accounting.
- Deferred requests.
- First-request behavior.
- Future eligibility calculation.
- Conservative accounting after interrupted requests.

Use controlled or mocked clocks and sleeping behavior where practical.

Do not make tests wait real minutes or hours.

### 21.6. HTTP client tests

Use mocked HTTP responses to test:

- Successful requests.
- HTTP 400.
- HTTP 401.
- HTTP 403.
- HTTP 429.
- HTTP 500.
- HTTP 502.
- HTTP 503.
- HTTP 504.
- Connection timeout.
- Read timeout.
- Invalid JSON.
- `Retry-After` handling.
- Retry attempt limits.
- Session reuse.
- Quota checks for retries.

Confirm that non-retryable errors do not produce additional uncontrolled attempts.

### 21.7. Response validation tests

Test:

- Valid weather response.
- Valid air-quality response.
- Missing timestamp array.
- Missing measurement arrays.
- Incorrect array lengths.
- Duplicate timestamps.
- Unordered timestamps.
- Missing hourly intervals.
- Incorrect first or final timestamp.
- Incorrect expected timestamp count.
- Missing unit metadata.
- Legitimate null measurements.
- Entirely null pollutant fields.
- Invalid measurement types.
- Requested and returned coordinate metadata.

### 21.8. Storage tests

Test:

- Correct directory construction.
- Correct date-range filenames.
- Original response-byte preservation.
- Temporary file creation.
- SHA-256 checksum generation.
- Safe publication.
- Existing-file protection.
- Corrupted-file detection.
- Interrupted writes.
- Directory creation.
- File and manifest reconciliation.

### 21.9. SQLite tests

Test:

- Database initialization.
- Table creation.
- Batch identity.
- Uniqueness constraints.
- Parameterized queries.
- Valid state transitions.
- Attempt recording.
- Quota history.
- Transaction behavior.
- Status recovery.
- Missing file reconciliation.
- Duplicate logical batch prevention.

### 21.10. Integration tests

Implement controlled integration tests covering the interaction between:

- Configuration.
- Province selection.
- Interval planning.
- Quota scheduling.
- HTTP retrieval.
- Validation.
- Raw storage.
- SQLite metadata.
- Final reporting.

Use mocked external HTTP responses for routine integration tests.

Live integration tests must be explicitly enabled and must not run automatically on every test execution.

### 21.11. Expansion and recovery tests

Demonstrate through controlled tests that:

- Adding a province creates only newly required jobs.
- Adding an older historical period does not re-download newer validated data.
- Repeated execution skips existing validated coverage.
- Overlapping requests do not cause unnecessary retrieval.
- Validated fallback files satisfy their parent coverage requirements.
- An interrupted ingestion can resume.
- Quota history survives process restart.
- Existing valid data remains unchanged.

Actual complete expansion to all 81 provinces is not required during this phase.

The objective is to verify that the architecture supports it.

### 21.12. Code quality

Use Ruff for linting and formatting.

Use type annotations where they improve clarity.

Use mypy where appropriate without introducing excessive typing complexity.

Report actual test and code-quality results.

Do not fabricate test coverage percentages or claim that tests passed without my execution output.

---

## 22. Repository structure for this phase

Introduce files and directories progressively.

The expected structure may eventually resemble:

```text
weather_analysis_pipeline/
├── config/
│   ├── provinces.yaml
│   ├── sources.yaml
│   └── ingestion.yaml
│
├── src/
│   └── weather_pipeline/
│       ├── __init__.py
│       ├── config.py
│       ├── reference.py
│       ├── planner.py
│       ├── quota.py
│       ├── scheduler.py
│       ├── http_client.py
│       ├── validation.py
│       ├── storage.py
│       ├── manifest.py
│       ├── ingestion.py
│       └── reporting.py
│
├── tests/
│   ├── test_config.py
│   ├── test_reference.py
│   ├── test_planner.py
│   ├── test_quota.py
│   ├── test_scheduler.py
│   ├── test_http_client.py
│   ├── test_validation.py
│   ├── test_storage.py
│   ├── test_manifest.py
│   └── test_ingestion.py
│
├── data/
│   ├── raw/
│   │   ├── reference/
│   │   ├── weather/
│   │   └── air_quality/
│   └── manifests/
│       └── ingestion.sqlite3
│
├── docs/
├── notebooks/
├── airflow/
├── dbt/
├── app/
├── pyproject.toml
├── uv.lock
└── README.md
```

This is an illustrative module structure, not a finalized requirement to create every listed file.

Some responsibilities may be combined when doing so improves readability and maintainability.

Discuss each module before implementing it.

Do not generate all empty modules in advance.

Keep `airflow/`, `dbt/`, and `app/` unchanged during this phase unless documentation updates require otherwise.

---

## 23. Version control and documentation

### 23.1. Git tracking

Commit:

- Python source code.
- Safe YAML configurations.
- Automated tests.
- Small synthetic test fixtures.
- Technical documentation.
- Dependency configuration changes.
- Updated uv lockfiles when dependencies change.
- README updates.
- Appropriate `.gitkeep` placeholders.

Do not commit:

- Actual raw datasets.
- SQLite operational databases.
- Temporary downloads.
- Generated ingestion logs.
- Virtual environments.
- Credentials.
- Actual `.env` files.
- Large generated reports or artifacts containing sensitive local information.

Verify `.gitignore` behavior before staging changes.

### 23.2. Git commits

Use focused, meaningful commits after verified implementation milestones.

Do not commit incomplete or unverified components merely to increase commit frequency.

Explain the purpose of each commit.

Do not use destructive Git operations or force pushes without explicit approval.

### 23.3. Technical documentation

Document:

- Approved geographic coverage.
- Approved historical date range.
- API sources.
- Source limitations.
- Approved variables and units.
- Configuration structure.
- Module responsibilities.
- Local raw storage conventions.
- Request scheduling.
- Quota estimation limitations.
- Retry behavior.
- Manifest design.
- File integrity verification.
- Failure recovery.
- Resumability.
- Expansion procedures.
- Actual ingestion results.

Keep documentation consistent with implemented behavior.

Update README status and implementation checkboxes only after successful verification.

---

## 24. Implementation roadmap and verification gates

Follow the implementation sequence below.

Do not provide the complete implementation in a single response.

### Step 1 — Inspect current project state and verify API documentation

Inspect the actual local working tree and existing source files.

Verify current official API specifications, quotas, counting rules, and applicable terms.

Do not reinstall the environment.

Do not retrieve environmental datasets.

Verification gate:

- Existing files identified.
- Repository state understood.
- Current provider constraints documented.

### Step 2 — Design and implement configuration management

Discuss the three approved YAML configuration files and their validation requirements.

Implement configuration loading and validation.

Verification gate:

- Valid configurations load successfully.
- Invalid configurations produce clear errors.
- Focused tests pass.

### Step 3 — Geographic reference retrieval and validation

Implement retrieval and original storage of the complete TürkiyeAPI reference JSON.

Validate all 81 province identifiers, names, regions, coordinates, and relevant reference attributes.

Verification gate:

- Original `provinces.json` exists.
- Actual reference structure is documented.
- Approved province identifiers are verified.
- Exactly 35 initial provinces are resolved.
- Initial regional distribution is verified.

### Step 4 — Date-range and ingestion planning

Implement generic date-range generation and source/province/interval planning.

Verification gate:

- Correct leap-year and partial-year intervals.
- Expected initial primary batch count.
- Historical and geographic expansion tests.

### Step 5 — SQLite manifest and quota metadata

Design and implement the operational SQLite database.

Verification gate:

- Database schema explained and created.
- Stable batch identities.
- Persistent attempt records.
- Valid state transitions.
- Relevant tests pass.

### Step 6 — Weighted quota manager and request scheduler

Implement conservative provider-aware quota estimation, persistent accounting, pacing, and request deferral.

Verification gate:

- All quota windows enforced.
- Restart-safe accounting.
- Controlled scheduling tests.

### Step 7 — Reusable HTTP client

Implement session management, timeouts, error handling, bounded retries, and integration with scheduling.

Verification gate:

- Mocked HTTP tests pass.
- Retry limits are verified.
- HTTP 403 and 429 behavior is verified.

### Step 8 — Environmental request construction and validation

Implement approved ERA5 and CAMS Europe request construction.

Implement structural response validation and completeness reporting.

Verification gate:

- Correct API parameters.
- All required variables present.
- Timestamp and array-length validation tests pass.
- Missing-value behavior verified.

### Step 9 — Atomic raw storage and integrity

Implement safe file writing, checksum generation, overwrite protection, and manifest reconciliation.

Verification gate:

- Original response bytes preserved.
- File naming correct.
- Interrupted writes and existing-file recovery tested.

### Step 10 — Integrated ingestion runner

Connect the reusable components into a controlled ingestion workflow.

Verification gate:

- Mocked end-to-end execution succeeds.
- Safe reruns verified.
- Interrupted execution recovery verified.

### Step 11 — Controlled live pilot

Execute the approved pilot requests.

Verification gate:

- Actual API responses validated.
- Source availability and geographic coverage reviewed.
- Actual request durations and file sizes recorded.
- Storage and metadata consistency verified.

### Step 12 — Full historical weather backfill

Retrieve the remaining ERA5 historical batches using the approved scheduler and recovery mechanisms.

Verification gate:

- Weather coverage report.
- File integrity report.
- Missing or failed intervals explicitly identified.
- Expected and actual counts reconciled.

### Step 13 — Full historical air-quality backfill

Retrieve the remaining CAMS Europe historical batches.

Verification gate:

- Air-quality coverage report.
- Pollutant completeness report.
- File integrity report.
- Expected and actual counts reconciled.

### Step 14 — Final reconciliation and expansion verification

Reconcile actual files, validated intervals, checksums, manifests, and expected source coverage.

Verify controlled recovery and expansion scenarios.

Verification gate:

- No unexplained file or manifest inconsistencies.
- Missing coverage explicitly documented.
- Geographic and temporal expansion behavior verified.

### Step 15 — Documentation and GitHub milestone

Update project documentation and README using actual verified results.

Review Git exclusions and commit appropriate source files, tests, configurations, and documentation.

Verification gate:

- Code and tests committed.
- Raw datasets remain local.
- Operational procedures documented.
- Repository accurately reflects implementation status.

---

## 25. Final acceptance criteria

This implementation phase is considered complete when the following conditions have been satisfied and verified.

### Geographic reference

- The original complete TürkiyeAPI response is preserved.
- All 81 reference province records have been validated.
- The approved 35 initial provinces have been resolved correctly.
- Geographic identifiers and coordinates are reliable.
- Future province additions are configuration-driven.

### Historical ingestion

- All eligible and available required weather intervals have been retrieved and validated.
- All eligible and available required air-quality intervals have been retrieved and validated.
- Any unavailable or incomplete source coverage is explicitly documented.
- Expected and actual hourly record counts are reconciled.
- Legitimate null values remain preserved.

### Raw storage

- Original JSON responses are preserved.
- Approved directory and filename conventions are followed.
- No unnecessary model-specific subdirectories exist.
- SHA-256 checksums are recorded.
- Validated files are protected against silent overwriting.
- Temporary or incomplete files are not mistaken for validated data.

### Reliability

- Quota usage is managed conservatively.
- API limits and access restrictions are respected.
- Retry attempts are bounded.
- Ingestion survives interruption and later resumption.
- Repeated execution avoids unnecessary downloads.
- Manifest and filesystem inconsistencies can be reconciled.

### Extensibility

- New provinces can be introduced through configuration.
- Older historical intervals can be introduced independently.
- Different provinces can have different source coverage.
- Existing data remains intact during expansion.
- Reusable ingestion components are compatible with future weekly Airflow orchestration.

### Testing and documentation

- Relevant automated tests have been executed successfully.
- Controlled live pilot results are documented.
- Actual ingestion metrics are recorded.
- Known limitations and unresolved failures are disclosed.
- Source code and safe configuration are committed to GitHub.
- Raw datasets and private metadata are excluded from Git.

If the provider cannot supply some approved historical data, distinguish successful infrastructure implementation from incomplete dataset coverage. Do not declare the historical archive fully complete while required intervals remain unresolved.

---

## 26. Architectural decisions that must not be reopened unnecessarily

The following decisions have been finalized:

| Component | Approved decision |
|---|---|
| Operating system | CachyOS GNOME |
| Shell | Fish |
| Project Python | Python 3.12 |
| Environment manager | uv |
| Geographic reference | TürkiyeAPI v2 |
| Reference coverage | All 81 provinces |
| Initial environmental coverage | Approved 35 provinces |
| Future geographic coverage | Gradually expand to 81 provinces |
| Initial historical interval | 2018-01-01 through 2026-10-25 |
| Future historical backfill | 2015–2017 |
| Temporal resolution | Hourly |
| Canonical time zone | UTC |
| Future daily aggregation | Europe/Istanbul |
| Weather source | Open-Meteo Historical Weather API |
| Weather model | ERA5 |
| Weather variables | 14 approved fields |
| Air-quality source | Open-Meteo Air Quality API |
| Air-quality domain | CAMS Europe |
| Air-quality variables | 8 approved fields |
| Raw format | Original uncompressed JSON |
| Environmental directory hierarchy | Source → province ID |
| Model-specific directories | Not required |
| File naming | YYYY-MM-DD_YYYY-MM-DD.json |
| Preferred batch granularity | Calendar year |
| Location count per request | One province |
| Execution model | Sequential |
| Concurrent requests | One |
| HTTP client | requests.Session |
| Request pacing | Randomized 8–12 seconds |
| Quota accounting | Persistent, conservative weighted accounting |
| Internal minute budget | 300 weighted calls |
| Internal hourly budget | 3,000 weighted calls |
| Internal daily budget | 8,000 weighted calls |
| Internal monthly budget | 240,000 weighted calls |
| Connection timeout | 15 seconds |
| Read timeout | 120 seconds |
| Maximum attempts | Three total |
| Transient retry policy | Exponential backoff with jitter |
| HTTP 403 | Stop and investigate |
| HTTP 429 | Stop or defer; respect provider instructions |
| Metadata store | SQLite |
| Integrity algorithm | SHA-256 |
| Configuration format | YAML |
| Missing-value policy | Preserve original nulls |
| File publication | Safe temporary files and atomic rename |
| Historical execution order | Weather before full air-quality backfill |
| Future incremental weather | Weekly |
| Future analytical warehouse | Snowflake |
| Future transformations | dbt |
| Future orchestration | Apache Airflow |
| Future dashboard | Streamlit and Plotly |

The provider's current technical restrictions must take precedence over our planning assumptions. Explain any necessary changes before implementation.

---

## 27. Instructions for your first response in the new conversation

Begin by briefly acknowledging the finalized requirements.

Do not summarize the entire project specification back to me.

Do not reopen the approved province selection, historical dates, storage format, directory hierarchy, or primary retrieval strategy.

Do not reinstall uv or recreate the existing virtual environment.

Start with **Step 1 only: current project inspection and verification of relevant API constraints**.

Provide a minimal set of safe, read-only commands compatible with Fish to inspect the current project working tree, existing configuration files, source directory, tests directory, and relevant local environment state.

Also verify the current official Open-Meteo API documentation and quota-counting rules before implementing the weighted quota estimator.

Do not send live environmental dataset requests.

Wait for my terminal output.

After verifying the current project state, explain the proposed configuration architecture before creating the first configuration file.

Continue one small, verified implementation step at a time.

Throughout the entire implementation, remember that the initial 35 provinces and 2018–2026 historical interval are only the first delivery milestone. The objective is to build a reusable, extensible data engineering system that can gradually integrate older historical periods, additional provinces, and future incremental weather records without breaking the existing pipeline.