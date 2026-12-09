# HR Workforce Analytics – AWS S3 & PySpark ETL Pipeline

## Project Overview

This project demonstrates a cloud-oriented data engineering pipeline designed to process employee, department and attendance data using AWS S3, Apache Spark and PySpark. The pipeline transforms raw HR data into validated, structured and analytics-ready datasets to support workforce reporting and business decision-making.

## Business Problem

HR data from multiple sources may contain duplicate records, missing values, invalid attendance entries and inconsistent employee information. These issues affect reporting accuracy and make manual data processing inefficient. The objective is to develop a scalable ETL pipeline that automates data processing, improves data quality and prepares reliable datasets for workforce analytics.

## Data Architecture

```mermaid
flowchart TD
    A[Employee, Department and Attendance CSV Files] --> B[AWS S3 - Raw Data Storage]
    B --> C[PySpark - Data Extraction and Processing]
    C --> D[Data Cleaning and Validation]
    D --> E[Accepted Records - Parquet]
    D --> F[Rejected Records]
    E --> G[Gold Layer - Business Transformations]
    G --> H[Analytics-Ready Datasets]
    H --> I[HR Reporting and Analytics]
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | ETL development and automation |
| Apache Spark / PySpark | Distributed data processing and transformations |
| AWS S3 | Cloud-based data storage |
| AWS IAM | Access management |
| Amazon Athena | SQL-based analysis of S3 datasets |
| Pandas | Local data verification and reconciliation |
| Apache Parquet | Columnar storage for processed datasets |
| PyCharm | Development environment |
| Git and GitHub | Version control and documentation |

## Pipeline Implementation

1. **Data ingestion:** Read employee, department and attendance datasets from the source layer.
2. **Data processing:** Use PySpark to standardize schemas, data types and formats.
3. **Data quality:** Identify missing values, duplicate records, invalid attendance hours and inconsistent relationships between datasets.
4. **Record segregation:** Separate accepted and rejected records for downstream processing and investigation.
5. **Data transformation:** Join validated datasets and calculate workforce metrics using business rules and aggregations.
6. **Gold-layer processing:** Prepare curated datasets for employee-level and department-level analytics.
7. **Verification:** Validate processed outputs, inspect unique employee identifiers and reconcile records across processing stages.

## Project Structure

```text
HR_S3_PySpark_ETL/
├── data/               # Source datasets (local)
├── output/             # Generated datasets (local)
├── pipeline.py         # ETL pipeline
├── quality_checks.py   # Data quality validation
├── gold_pipeline.py    # Gold-layer transformations
├── verify_gold.py      # Gold output verification
├── test_spark.py       # Spark environment testing
├── test.py             # Local data verification
├── .gitignore
└── README.md
```

Source and generated data directories may be excluded from version control. Configure local paths and AWS access before running the pipeline. Never commit credentials or confidential employee data.

## Business Outcomes

- Improved reliability of HR datasets through automated validation.
- Reduced manual data cleaning and transformation effort.
- Analytics-ready datasets for workforce attendance and department-level reporting.
- Separation of accepted and rejected records to support data quality investigation.
- A scalable processing approach using Apache Spark and cloud storage.

## Future Enhancements

- Automated orchestration using Apache Airflow.
- Further incremental ingestion and idempotent processing tests.
- Extended monitoring, alerting and reconciliation.
- Integration with Databricks, Delta Lake and Snowflake as part of a broader cloud modernization architecture.

## Author

Naveen Kumar — Data Engineering Portfolio Project
