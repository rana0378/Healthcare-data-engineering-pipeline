
# Healthcare Data Engineering Pipeline

## Project Overview

An end-to-end healthcare data engineering project built
using Databricks, PySpark, Delta Live Tables (DLT),
Delta Lake and Unity Catalog.

The project implements a Medallion Architecture
(Bronze, Silver and Gold) to transform raw healthcare
data into structured, analytics-ready datasets and
healthcare performance indicators.

The pipeline processes synthetic patient records,
clinical encounters, vital signs, laboratory results
and medication orders containing intentional data
quality issues.

---

## Project Objectives

- Build an end-to-end healthcare data pipeline.
- Implement incremental data ingestion using Auto Loader.
- Apply Medallion Architecture for data transformation.
- Handle missing, duplicate and inconsistent records.
- Implement Slowly Changing Dimension Type 2 (SCD Type 2).
- Integrate clinical data from multiple sources.
- Generate healthcare KPIs for analytical reporting.
- Explore scalable batch and streaming data processing.

---

## Architecture

```mermaid
flowchart TD
    A[Synthetic Healthcare Data] --> B[Unity Catalog Volumes]
    B --> C[Auto Loader - JSON Ingestion]
    C --> D[Bronze Layer]
    D --> E[Silver Layer]
    E --> F[Gold Layer]
    D --> F
    F --> G[Healthcare Analytics and KPIs]

    D --> D1[Raw Patient Records]
    D --> D2[Clinical Encounters]
    D --> D3[Vital Signs]
    D --> D4[Laboratory Results]
    D --> D5[Medication Orders]

    E --> E1[Patient Dimension - SCD Type 2]
    E --> E2[Clinical Encounter Fact]
    E --> E3[Unified Lab and Vitals Fact]

    F --> F1[Readmission Rate]
    F --> F2[Average Length of Stay]
    F --> F3[Clinical Alerts]
    F --> F4[Medication Variance]
```

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline development |
| PySpark | Distributed data processing |
| Apache Spark | Batch and streaming computation |
| Databricks | Data engineering platform |
| Delta Lake | Lakehouse table storage |
| Delta Live Tables | Declarative pipeline development |
| Unity Catalog | Data governance and organisation |
| Auto Loader | Incremental JSON ingestion |
| Faker | Synthetic healthcare data generation |
| SQL | Catalog and schema management |

---

## Dataset

Synthetic healthcare data is generated using Python
and the Faker library with intentionally introduced
data quality issues.

The data generation script targets approximately
116,000 records across five healthcare entities.

| Dataset | Approximate Records |
|---|---:|
| Patients | 5,150 |
| Clinical Encounters | 15,150 |
| Observations and Vital Signs | 50,500 |
| Laboratory Results | 25,250 |
| Medication Orders | 20,200 |
| Total | 116,250 |

Record counts are approximate and may vary based
on the data generation logic.

No real patient records are used in this project.

### Data Quality Challenges

- Missing and null values
- Duplicate patient records
- Patient name variations
- Invalid date and timestamp formats
- Inconsistent categorical values
- Malformed JSON structures
- Invalid numerical measurements
- Orphaned clinical records
- Inconsistent measurement units
- Late-arriving laboratory results

---

## Medallion Architecture

### Bronze Layer — Raw Data Ingestion

The Bronze layer ingests raw JSON files from Unity
Catalog Volumes using Databricks Auto Loader.

Features:

- Streaming data ingestion
- Incremental file processing
- Automatic schema evolution
- Rescued data column for unexpected fields
- Ingestion timestamp tracking
- Raw data preservation

Bronze tables:

| Table | Description |
|---|---|
| bronze_patients | Raw patient information |
| bronze_encounters | Clinical encounter records |
| bronze_observations | Vital signs and observations |
| bronze_lab_results | Laboratory test results |
| bronze_medication_orders | Medication order records |

---

### Silver Layer — Data Cleaning and Transformation

The Silver layer transforms raw healthcare data
into structured datasets suitable for analytics.

#### Patient Dimension

Table: `dim_patients`

- Patient name standardisation
- Date of birth parsing
- Gender standardisation
- JSON address extraction
- Missing-value handling
- Soundex-based patient identity matching
- SCD Type 2-style historical tracking
- Current patient record identification

#### Clinical Encounter Fact

Table: `fact_clinical_encounters`

- Admission and discharge timestamp parsing
- Visit type standardisation
- Patient and encounter integration
- Filtering of invalid patient references
- Length-of-stay calculation
- Patient demographic enrichment

#### Unified Laboratory and Vitals Fact

Table: `fact_lab_vitals_unified`

- Integration of laboratory and observation data
- Measurement code standardisation
- Numerical value validation
- Measurement unit standardisation
- Reference range extraction
- Abnormal laboratory result identification

---

### Gold Layer — Healthcare Analytics

The Gold layer uses batch transformations to
generate four healthcare analytical indicators.

#### 1. Patient Readmission Rate

Table: `kpi_readmission_rate`

Identifies subsequent encounters involving the
same patient and chief complaint within 30 days
of discharge.

#### 2. Average Length of Stay

Table: `kpi_average_length_of_stay`

Calculates average and median length of stay
in hours, grouped by department, visit type
and admission date.

#### 3. Clinical Alert Acknowledgment

Table: `kpi_clinical_alerts`

Uses abnormal laboratory results and subsequent
medication orders to calculate an illustrative
60-minute acknowledgment indicator.

#### 4. Medication Variance Analysis

Table: `kpi_medication_variance`

Compares medication order timestamps against
the earliest recorded observation timestamp
within the same encounter.

The clinical alert and medication variance
metrics use simplified analytical proxies
for demonstration purposes.

---

## Pipeline Summary

| Layer | Number of Tables | Processing |
|---|---:|---|
| Bronze | 5 | Streaming ingestion |
| Silver | 3 | Batch and streaming transformations |
| Gold | 4 | Batch aggregations |
| Total | 12 | End-to-end data pipeline |

---

## Repository Structure

```text
healthcare-data-engineering-pipeline/
│
├── Healthcare_Project/
│   ├── 03_healthcare_data_setup.py
│   └── DLT_PIPELINE.py
│
├── manifest.mf
└── README.md
```

### File Descriptions

| File | Description |
|---|---|
| 03_healthcare_data_setup.py | Environment setup and synthetic data generation |
| DLT_PIPELINE.py | Bronze, Silver and Gold pipeline transformations |
| manifest.mf | Databricks workspace export metadata |
| README.md | Project documentation |

---

## Setup and Execution

### Prerequisites

- Databricks workspace
- Unity Catalog access
- Delta Live Tables-compatible pipeline environment
- Python and PySpark
- Faker library
- Permissions to create catalogs, schemas and volumes

### Step 1: Configure the Environment

Import `03_healthcare_data_setup.py` into
the Databricks workspace as a notebook.

The setup notebook creates the following resources:

Catalog: healthcare_project

Bronze Schema: bronze_schema

Volume: raw

Volume Path:

/Volumes/healthcare_project/bronze_schema/raw

### Step 2: Generate Synthetic Healthcare Data

Execute the setup notebook to generate synthetic
healthcare datasets.

The Faker library is installed within the
setup notebook.

Important: The setup notebook contains a reset
step that deletes existing source files from
the configured data folders. Run it only in
a dedicated test environment.

### Step 3: Configure the Pipeline

Create a Databricks declarative data pipeline
using `DLT_PIPELINE.py` as the source.

Ensure the following schemas exist:

- healthcare_project.bronze_schema
- healthcare_project.silver_schema
- healthcare_project.gold_schema

Configure the required catalog permissions and
pipeline settings for the Databricks environment.

### Step 4: Execute the Pipeline

Run the pipeline to process healthcare data
through the Bronze, Silver and Gold layers.

### Step 5: Explore the Results

Inspect the resulting Delta tables and query
the Gold layer using Databricks SQL.

Example:

```sql
SELECT *
FROM healthcare_project.gold_schema.kpi_readmission_rate;
```

---

## Key Engineering Concepts Demonstrated

- Medallion Architecture
- Lakehouse Architecture
- Distributed data processing
- Streaming and batch processing
- Incremental data ingestion
- Schema evolution
- Data cleansing and transformation
- Dimensional modelling
- Slowly Changing Dimension Type 2
- Patient identity matching
- Data integration
- Healthcare KPI development
- Data governance using Unity Catalog

---

## Business Applications

The project demonstrates how healthcare data
engineering can support:

- Hospital operational analytics
- Patient readmission analysis
- Resource planning
- Length-of-stay monitoring
- Laboratory result analysis
- Medication workflow analysis
- Healthcare reporting and decision support

---

## Limitations and Future Enhancements

- Add formal data quality expectations and monitoring.
- Improve patient identity resolution and deduplication.
- Implement explicit handling of late-arriving data.
- Validate readmission calculations for repeated matches.
- Strengthen incremental SCD Type 2 change tracking.
- Use clinically validated definitions for healthcare KPIs.
- Develop Power BI or Databricks SQL dashboards.
- Integrate machine learning for readmission prediction.
- Implement automated pipeline testing and CI/CD.

This project is an educational demonstration using
synthetic healthcare data. It is not intended for
clinical decision-making or production healthcare use.

---

## Author

**Rana Nandy**

B.Tech in Computer Science and Engineering

SRM Institute of Science and Technology (SRMIST)

Technical Interests: Artificial Intelligence,
Machine Learning, Data Engineering and Cloud Computing.

GitHub: https://github.com/rana0378
