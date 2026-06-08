# PySpark Incremental Data Pipeline

A data engineering project inspired by work completed during a Data Engineering internship.

This repository contains a sanitized implementation of an incremental data processing pipeline built using PySpark and Apache Airflow. The project demonstrates techniques commonly used in production data engineering environments, including data ingestion, normalization, deduplication, incremental updates, and workflow orchestration.

All company-specific data, credentials, table names, and proprietary business logic have been removed or replaced with generic examples.

## Features

* Incremental data ingestion
* Record normalization and cleansing
* Deduplication logic
* Existing record updates
* New record detection
* Automated workflow orchestration with Airflow
* JDBC-based database integration
* PySpark DataFrame transformations

## Tech Stack

* Python
* PySpark
* Apache Spark
* Apache Airflow
* Oracle JDBC
* Hive

## Data Processing Flow

Database → PySpark Extraction → Data Normalization → Incremental Merge Logic → Deduplication → Target Table

## Incremental Merge Logic

The pipeline implements an incremental update strategy designed to efficiently process new data without rebuilding the entire dataset during every execution.

### Step 1: Normalize Incoming Records

Records are standardized before processing to ensure consistent identifier formatting.

```sql
SELECT
    CASE
        WHEN msisdn LIKE '7%' AND LENGTH(msisdn) = 10
        THEN CONCAT('7', msisdn)
        ELSE msisdn
    END AS msisdn
FROM incoming_data;
```

### Step 2: Identify Existing Records Requiring Updates

Records that already exist in the target dataset are detected and marked for update.

```sql
SELECT
    e.msisdn
FROM existing_records e
INNER JOIN incoming_updates u
    ON e.msisdn = u.msisdn;
```

### Step 3: Preserve Unchanged Records

Existing records that are not present in the latest update are retained.

```sql
SELECT e.*
FROM existing_records e
LEFT ANTI JOIN incoming_updates u
    ON e.msisdn = u.msisdn;
```

### Step 4: Detect New Records

Records appearing in the incoming dataset but not in the target dataset are identified for insertion.

```sql
SELECT u.*
FROM incoming_updates u
LEFT ANTI JOIN existing_records e
    ON u.msisdn = e.msisdn;
```

### Step 5: Merge Results

Updated records, unchanged records, and newly discovered records are combined into the final dataset.

```sql
SELECT DISTINCT *
FROM (
    SELECT * FROM updated_records
    UNION ALL
    SELECT * FROM unchanged_records
    UNION ALL
    SELECT * FROM new_records
);
```

### Engineering Benefits

This approach provides:

* Incremental processing instead of full table rebuilds
* Reduced computational overhead
* Deduplication of records
* Efficient update and insert handling
* Improved scalability for large datasets
* Better suitability for scheduled batch processing workflows

## Airflow Orchestration

The project includes an Apache Airflow DAG responsible for:

* Scheduling pipeline execution
* Managing task dependencies
* Running automated data processing jobs
* Supporting retry and failure handling mechanisms

## Key Engineering Concepts

* ETL pipelines
* Incremental processing
* Distributed data processing
* Workflow scheduling
* Data quality management
* Large-scale batch processing

## What I Learned

This project helped me gain practical experience with:

* PySpark DataFrame transformations
* Incremental ETL design patterns
* Apache Airflow workflow orchestration
* JDBC integration with relational databases
* Data normalization and deduplication strategies
* Large-scale batch processing concepts
* Production-inspired data engineering workflows

## Repository Structure

```text
.
├── offline_param_pipeline.py
├── airflow_dag.py
├── requirements.txt
├── .gitignore
└── README.md
```
