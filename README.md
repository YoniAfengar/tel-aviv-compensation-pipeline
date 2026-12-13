<p align="center">
  <img src="docs/images/banner.png" alt="Tel Aviv Business Compensation Analytics" width="100%">
</p>

<h1 align="center">Tel Aviv Business Compensation Analytics</h1>

<p align="center">
  <strong>From Municipal Raw Data to Business Intelligence</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white">
  <img src="https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white">
  <img src="https://img.shields.io/badge/Databricks-Cloud-FF3621?logo=databricks&logoColor=white">
  <img src="https://img.shields.io/badge/Delta_Lake-Enabled-00ADD8">
  <img src="https://img.shields.io/badge/Tests-15_Passed-success">
</p>

<p align="center">
  Developed by <strong>Yonatan Afengar | Data Engineer</strong>
</p>

---

## Project at a Glance

| Metric | Result |
| :--- | ---: |
| Baseline Model Compensation | **8,682,092,600 ILS** |
| Historical Eligibility Model Compensation | **5,989,278,800 ILS** |
| Compensation Difference | 2,692,813,800 ILS |
| Estimated Reduction | 31.02% |
| Source Business Records | 37,398 |
| Source Closure Records | 2,006 |
| Affected Businesses — Baseline Model | 11,814 |
| Affected Streets — Baseline Model | 87 |
| Databricks Delta Tables | 13 |
| Exported CSV Datasets | 8 |
| Automated Tests | 15 Passed |

> These results represent modeled compensation estimates,
> not actual municipal payments or verified business losses.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Solution Architecture](#solution-architecture)
- [Technology Stack](#technology-stack)
- [Data Sources](#data-sources)
- [Medallion Architecture](#medallion-architecture)
- [Compensation Models](#compensation-models)
- [Business Insights](#business-insights)
- [Databricks Implementation](#databricks-implementation)
- [Pipeline Orchestration](#pipeline-orchestration)
- [Analytics Dashboard](#analytics-dashboard)
- [Testing and Data Quality](#testing-and-data-quality)
- [Engineering Decisions](#engineering-decisions)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
- [Data Outputs](#data-outputs)
- [Assumptions and Limitations](#assumptions-and-limitations)
- [Project Deliverables](#project-deliverables)
- [Future Improvements](#future-improvements)
- [Author](#author)

---

## Project Overview

This portfolio project is adapted from a technical take-home exercise.

Street closures can affect local businesses and create
financial exposure for municipalities.

This project implements an end-to-end data engineering
pipeline that estimates compensation associated with
street closures in Tel Aviv during 2023.

The solution combines two independent municipal data
sources, processes them through a Medallion Architecture,
implements business rules, and delivers analytical results
through an interactive Databricks dashboard.

Two compensation models are implemented:

- **Baseline Model:** uses street closure dates as the
  primary eligibility condition.
- **Historical Eligibility Model:** introduces business establishment
  dates as an additional eligibility condition.

The comparison demonstrates how an additional business
assumption can materially affect financial estimates.

---

## Solution Architecture

<p align="center">
  <img src="docs/images/architecture.png" alt="Solution Architecture" width="100%">
</p>

The architecture supports both local and cloud execution.

| Component | Local | Cloud |
| :--- | :--- | :--- |
| Processing | PySpark | Databricks Serverless |
| Storage | Parquet | Delta Lake |
| Raw Data | Local Files | Unity Catalog Volume |
| Organization | Layer Directories | Unity Catalog Schemas |
| Orchestration | Python CLI | Databricks Jobs |
| Serving | CSV Datasets | Databricks Dashboard |
| Validation | Pytest | Notebook Assertions |

The local ingestion process downloads the municipal data.
The same source snapshot is uploaded manually to the
Databricks Volume for cloud execution.

Both environments implement the two compensation models.

---

## Technology Stack

| Technology | Purpose |
| :--- | :--- |
| Python 3.11 | Pipeline development |
| PySpark 3.5.3 | Local data processing |
| Java 17 | Local Spark runtime |
| Parquet | Local analytical storage |
| Databricks | Cloud data platform |
| Delta Lake | Managed analytical tables |
| Unity Catalog | Data organization and governance |
| Databricks Jobs | Pipeline orchestration |
| Databricks SQL | Business analytics |
| Databricks Dashboards | Data visualization |
| Pytest | Automated testing |
| uv | Dependency management |
| Git | Version control |

---

## Data Sources

### Street Closures

Municipal historical street closure records in CSV format.

[Street Closures CSV](https://storage.googleapis.com/test_onedatai/rechov_sagur.csv)

Each record contains a closure identifier, start and end
dates, and two street names that must be considered
independently.

**Source records:** 2,006

### Business Records

Municipal business information retrieved from an
ArcGIS REST API.

[ArcGIS Business API](https://gisn.tel-aviv.gov.il/arcgis/rest/services/IView2/MapServer/925/query)

Relevant attributes include:

- Business identifier.
- Street name and house number.
- Business category.
- Business area.
- Establishment date.
- Record import timestamp.

**Source records:** 37,398

### Reliable API Ingestion

The ingestion process implements:

- Pagination using 1,000 records per page.
- Up to five attempts per request.
- Exponential backoff.
- Deterministic ordering by OBJECTID.
- Duplicate OBJECTID detection.
- Expected record count validation.

Implementation: [`src/ingestion.py`](src/ingestion.py)

---

## Medallion Architecture

### Bronze — Raw Data

Preserves source data with minimal structural
transformations and ingestion timestamps.

| Dataset | Records |
| :--- | ---: |
| Street Closures | 2,006 |
| Businesses | 37,398 |

Implementation: [`src/bronze.py`](src/bronze.py)

### Silver — Clean and Normalize

Responsibilities:

- Flatten nested API business attributes.
- Parse closure dates and business timestamps.
- Normalize whitespace in street names.
- Expand both streets from each closure record.
- Replace missing closure end dates with start dates.
- Convert business area to decimal values.
- Deduplicate businesses using their latest imported record.
- Separate invalid records into quarantine datasets.

| Dataset | Records |
| :--- | ---: |
| Clean Street Closures | 3,854 |
| Clean Businesses | 37,382 |
| Closure Rejects | 0 |
| Business Rejects | 16 |

Implementation: [`src/silver.py`](src/silver.py)

### Gold — Business Analytics

Responsibilities:

- Restrict closure periods to 2023.
- Expand closure intervals into individual calendar days.
- Deduplicate overlapping street closure dates.
- Join eligible businesses with affected streets.
- Calculate compensation using two eligibility models.
- Aggregate daily compensation by business and street.
- Calculate cost per area and additional business metrics.

| Dataset | Baseline Model | Historical Eligibility Model |
| :--- | ---: | ---: |
| Unique Street Closure Days | 8,427 | Shared |
| Daily Compensation | 1,376,287 | 943,230 |
| Annual Business Compensation | 11,814 | 8,026 |
| Annual Street Compensation | 87 | 85 |

Implementation: [`src/gold.py`](src/gold.py)

---

## Compensation Models

### Shared Compensation Formula

Both models use the same compensation calculation:

```text
Daily Compensation = MIN(Business Area × 100, 10,000)

Annual Compensation = SUM(Eligible Daily Compensation)

Cost per Area = Annual Compensation / Business Area
```

### Calculation Examples

| Business Area | Eligible Days | Daily Compensation | Annual Compensation |
| ---: | ---: | ---: | ---: |
| 25 | 2 | 2,500 ILS | 5,000 ILS |
| 100 | 3 | 10,000 ILS | 30,000 ILS |
| 200 | 3 | 10,000 ILS | 30,000 ILS |

### Eligibility Rules

| Rule | Baseline Model | Historical Eligibility Model |
| :--- | :---: | :---: |
| Street matching | Yes | Yes |
| Both streets considered | Yes | Yes |
| Once per business per day | Yes | Yes |
| Calendar year 2023 | Yes | Yes |
| Daily cap of 10,000 ILS | Yes | Yes |
| Establishment date restriction | No | Yes |

The Baseline Model is the primary analytical model.

The Historical Eligibility Model is an additional sensitivity analysis
that excludes compensation dates before a business's
establishment and excludes businesses with missing
establishment dates.

This additional condition is a sensitivity analysis assumption.

### Model Comparison

| Metric | Baseline Model | Historical Eligibility Model |
| :--- | ---: | ---: |
| Affected Businesses | 11,814 | 8,026 |
| Affected Streets | 87 | 85 |
| Compensated Business Days | 1,376,287 | 943,230 |
| Total Compensation | 8,682,092,600 | 5,989,278,800 |
| Maximum Daily Compensation | 10,000 | 10,000 |

All monetary values are in ILS.

**Difference:** 2,692,813,800 ILS

**Reduction under the Historical Eligibility Model:** 31.02%

The implementation shares the compensation logic
between both models, avoiding unnecessary duplication.

### Additional Metrics

- Affected days.
- Average daily compensation.
- Number of days when the cap was applied.
- Annual compensation per unit of area.
- Number of affected businesses per street.
- Total compensated business days per street.
- Average annual compensation per business.
- Street-level compensation per unit of total business area.

---

## Business Insights

The following results relate to the primary Baseline Model.

### Top 10 Streets by Estimated Compensation

| Rank | Street | Estimated Compensation (ILS) | Share |
| ---: | :--- | ---: | ---: |
| 1 | אבן גבירול | 1,667,575,500 | 19.21% |
| 2 | אלנבי | 1,447,297,500 | 16.67% |
| 3 | הרצל | 1,207,456,500 | 13.91% |
| 4 | רוטשילד | 851,568,800 | 9.81% |
| 5 | הירקון | 415,750,400 | 4.79% |
| 6 | שדה יצחק | 370,163,200 | 4.26% |
| 7 | אילת | 332,080,800 | 3.82% |
| 8 | יפו | 236,494,800 | 2.72% |
| 9 | פרנקל ידידיה | 230,111,500 | 2.65% |
| 10 | יפת | 216,984,300 | 2.50% |

### Key Findings

**Compensation concentration**

The three highest-compensation streets account for
approximately 49.8% of total estimated compensation.

**Geographical exposure**

The ten highest-compensation streets represent
approximately 80.3% of the total modeled exposure.

**Sensitivity to eligibility assumptions**

Introducing the establishment date restriction reduces
estimated compensation by approximately 2.69 billion ILS,
or 31.02% relative to the Baseline Model.

This demonstrates the importance of historical data
availability and explicit business eligibility rules.

**Financial exposure control**

The daily cap prevents larger businesses from exceeding
the maximum daily compensation of 10,000 ILS.

---

## Databricks Implementation

The cloud implementation uses Databricks Serverless,
Unity Catalog and managed Delta Lake tables.

<p align="center">
  <img src="docs/images/unity_catalog.png" alt="Unity Catalog Medallion Layers" width="100%">
</p>

### Unity Catalog Organization

```text
workspace
│
├── tel_aviv_bronze
│   ├── businesses
│   ├── street_closures
│   └── raw_files (Volume)
│
├── tel_aviv_silver
│   ├── businesses
│   ├── street_closures
│   ├── business_rejects
│   └── closure_rejects
│
└── tel_aviv_gold
    ├── closure_days
    ├── daily_compensation
    ├── business_compensation
    ├── street_compensation
    ├── daily_compensation_adjusted
    ├── business_compensation_adjusted
    └── street_compensation_adjusted
```

**13 managed Delta tables and one raw-data Volume.**

### Local and Cloud Reconciliation

| Metric | Local | Databricks |
| :--- | ---: | ---: |
| Baseline Business Days | 1,376,287 | 1,376,287 |
| Baseline Businesses | 11,814 | 11,814 |
| Baseline Streets | 87 | 87 |
| Baseline Compensation | 8,682,092,600 | 8,682,092,600 |
| Historical Eligibility Business Days | 943,230 | 943,230 |
| Historically Eligible Businesses | 8,026 | 8,026 |
| Historical Eligibility Streets | 85 | 85 |
| Historical Eligibility Compensation | 5,989,278,800 | 5,989,278,800 |

Both environments produced identical summary metrics
using the same source snapshot.

[Databricks Pipeline Notebook](databricks/notebooks/compensation_pipeline.ipynb)

---

## Pipeline Orchestration

The cloud pipeline is orchestrated using Databricks Jobs.

<p align="center">
  <img src="docs/images/scheduler.png" alt="Successful Scheduled Pipeline Configuration" width="100%">
</p>

| Configuration | Value |
| :--- | :--- |
| Trigger | Weekly - Sunday, 08:00 (Asia/Jerusalem) |
| Compute | Serverless |
| Verified Execution | Succeeded |
| Validation | Automated Assertions |

The Job executes all Medallion layers, both compensation
models, and cloud data quality checks.

A complete manual execution of the updated Job
was verified successfully.

The weekly schedule is configured and active.
Execution initiated by the weekly trigger itself
has not yet been verified.

The scheduled process uses the source snapshot
already stored in the Unity Catalog Volume.

---

## Analytics Dashboard

<p align="center">
  <img src="docs/images/dashboard.png" alt="Tel Aviv Compensation Analytics Dashboard" width="100%">
</p>

The published dashboard presents business compensation
results using five SQL datasets.

### Primary Baseline Model

- Total estimated compensation.
- Number of affected businesses.
- Number of affected streets.
- Compensated business days.

### Model Comparison

- Historical Eligibility compensation.
- Compensation difference.
- Percentage reduction.

### Analytical Visualizations

- Top 10 streets by estimated compensation.
- Monthly compensation trend.
- Detailed street compensation breakdown.

The visualizations query the Gold layer directly.

[Dashboard Configuration](databricks/dashboard/compensation_dashboard.lvdash.json)

The submission package also includes an offline PDF export.

---

## Testing and Data Quality

<p align="center">
  <img src="docs/images/tests.png" alt="All 15 Automated Tests Passed" width="100%">
</p>

| Test Category | Tests | Result |
| :--- | ---: | :---: |
| Gold Business Rules | 8 | Passed |
| Silver Transformations | 4 | Passed |
| Real Data Quality | 2 | Passed |
| Model Consistency | 1 | Passed |
| **Total** | **15** | **Passed** |

### Automated Validation

- Unique business identifiers.
- Unique business and compensation date combinations.
- Correct daily compensation calculation.
- Positive compensation values.
- Maximum daily compensation of 10,000 ILS.
- Compensation restricted to 2023.
- Correct establishment date eligibility.
- Consistency between daily, business and street totals.
- Historical Eligibility compensation records contained within
  the Baseline Model.
- Historical Eligibility total not exceeding the Baseline Model total.

The Databricks notebook also contains automated
assertions for both models and model consistency.

All cloud validation checks passed.

Test sources: [`tests/`](tests/)

---

## Engineering Decisions

### Reliable Source Ingestion

API pagination, retry handling and record count validation
were implemented to prevent incomplete ingestion.

### Overlapping Closure Events

Closure intervals are expanded into individual days
and deduplicated before joining with businesses.

This prevents businesses from receiving compensation
multiple times for the same date.

### Deterministic Deduplication

Business records are deduplicated using their latest
import timestamp, with OBJECTID as a tie-breaker.

### Historical Eligibility

The current business snapshot is not a complete
historical representation of businesses in 2023.

Rather than silently imposing an additional eligibility
condition, the pipeline implements and compares two models.

### Reproducible Execution

Derived datasets are overwritten on repeated execution,
preventing duplicate output accumulation when processing
the same source snapshot.

### Local and Cloud Validation

Both implementations were validated independently
and their summary metrics were reconciled.

---

## Project Structure

```text
tel-aviv-compensation-pipeline/
│
├── src/
│   ├── __init__.py
│   ├── ingestion.py
│   ├── bronze.py
│   ├── silver.py
│   ├── gold.py
│   ├── export.py
│   └── pipeline.py
│
├── tests/
│   ├── test_gold.py
│   ├── test_silver.py
│   └── test_data_quality.py
│
├── databricks/
│   ├── notebooks/
│   │   └── compensation_pipeline.ipynb
│   └── dashboard/
│       └── compensation_dashboard.lvdash.json
│
├── docs/
│   └── images/
│       ├── banner.png
│       ├── architecture.png
│       ├── dashboard.png
│       ├── unity_catalog.png
│       ├── scheduler.png
│       └── tests.png
│
├── data/                  # Generated locally
├── outputs/               # Generated CSV datasets
├── .gitignore
├── .python-version
├── pyproject.toml
├── uv.lock
└── README.md
```

Raw data, generated outputs and offline HTML/PDF
exports are excluded from Git.

---

## Getting Started

### Prerequisites

- Python 3.11
- Java 17
- uv

### 1. Install Dependencies

```bash
uv python install 3.11
uv sync --locked --python 3.11
```

### 2. Configure Java

For macOS with Homebrew:

```bash
brew install openjdk@17

export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

java -version
```

For other operating systems, configure JAVA_HOME
to point to the installed Java 17 runtime.

### 3. Run the Complete Pipeline

```bash
uv run python -m src.pipeline
```

The pipeline downloads source data, builds Bronze,
Silver and Gold datasets, calculates both compensation
models and exports eight CSV datasets.

### 4. Reuse an Existing Source Snapshot

```bash
uv run python -m src.pipeline --skip-ingestion
```

### 5. Run Automated Tests

After generating the pipeline datasets:

```bash
uv run python -m pytest tests/ -v
```

Expected result for the evaluated snapshot:

```text
15 passed
```

### 6. Reproduce the Databricks Implementation

1. Import the provided notebook into Databricks.
2. Configure compatible Serverless compute.
3. Create the Medallion schemas and raw Volume.
4. Upload the source files to:

```text
/Volumes/workspace/tel_aviv_bronze/raw_files/rechov_sagur.csv
/Volumes/workspace/tel_aviv_bronze/raw_files/businesses.json
```

5. Execute the notebook.
6. Verify all automated assertions.
7. Import the provided dashboard configuration.
8. Configure a Databricks Job with a weekly trigger.

Adjust catalog names, paths and permissions as required
by the target Databricks environment.

---

## Data Outputs

The pipeline generates eight CSV datasets.

| Dataset | Records |
| :--- | ---: |
| clean_street_closures.csv | 3,854 |
| clean_businesses.csv | 37,382 |
| closure_rejects.csv | 0 |
| business_rejects.csv | 16 |
| business_compensation_2023.csv | 11,814 |
| street_compensation_2023.csv | 87 |
| business_compensation_adjusted_2023.csv | 8,026 |
| street_compensation_adjusted_2023.csv | 85 |

The four annual compensation datasets represent
business-level and street-level results for both models.

Daily compensation datasets are stored in Parquet
locally and Delta Lake in Databricks.

The evaluated source snapshot was retrieved
on December 13, 2026.

Future source downloads may produce different results.

---

## Assumptions and Limitations

- The available business data is a current snapshot,
  not a complete historical snapshot of 2023.
- Historical changes in business area, location and
  operating status are not available.
- Street matching uses normalized street names
  rather than exact geographical closure segments.
- Closure dates are inclusive calendar days.
- Partial-day closure hours are not modeled.
- Businesses with missing or non-positive area
  are excluded.
- Records without business identifiers are filtered
  before business deduplication.
- Missing establishment dates are excluded only
  from the Historical Eligibility Model.
- Cloud scheduling processes an existing source
  snapshot rather than automatically refreshing the API.
- Local and cloud summary metrics were reconciled,
  but full row-level reconciliation was not performed.
- Both models are analytical estimates rather than
  official municipal compensation assessments.

---

## Project Deliverables

### Core Capabilities

| Requirement | Status |
| :--- | :---: |
| CSV and API Ingestion | Completed |
| PySpark Medallion Pipeline | Completed |
| Data Cleaning and Normalization | Completed |
| Business Compensation Rules | Completed |
| Annual Compensation per Business | Completed |
| Annual Compensation per Street | Completed |
| Cost per Area | Completed |
| Additional Business Metrics | Completed |
| Cleaned and Final Data Outputs | Generated |

### Cloud and Analytics Capabilities

| Requirement | Status |
| :--- | :---: |
| Databricks Implementation | Completed |
| Scheduler | Configured and Manually Verified |
| Interactive Dashboard | Completed |
| Additional Business Insights | Completed |

### Additional Engineering Features

| Feature | Status |
| :--- | :---: |
| Automated Tests | 15 Passed |
| Alternative Compensation Model | Implemented |
| API Pagination and Retries | Implemented |
| Quarantine Datasets | Implemented |
| Local and Cloud Summary Reconciliation | Passed |
| Documentation and Visual Evidence | Completed |

---

## Future Improvements

- Automate source refresh in Databricks.
- Introduce incremental ingestion and checkpointing.
- Parameterize the compensation year, rate and cap.
- Obtain historical business snapshots.
- Introduce geographical matching using spatial data.
- Implement full row-level reconciliation.
- Add CI/CD for automated testing and deployment.
- Introduce operational monitoring and failure alerts.

---

## Author

**Yonatan Afengar**

Data Engineer

Focused on building reliable, reproducible and
maintainable data pipelines using modern data
engineering technologies.

[GitHub Profile](https://github.com/YoniAfengar)

---

<p align="center">
  <strong>Raw Data → Reliable Pipelines → Business Insights</strong>
</p>
