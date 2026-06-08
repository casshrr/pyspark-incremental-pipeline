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

## Key Engineering Concepts

* ETL pipelines
* Incremental processing
* Distributed data processing
* Workflow scheduling
* Data quality management
* Large-scale batch processing
