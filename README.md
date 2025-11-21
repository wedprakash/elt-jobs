Purpose & Scope
Purpose

The ELT framework is designed to standardize ELT pipeline development, enabling fast, configuration-driven pipelines with minimal coding. It also supports AI-assisted ELT development, allowing automated generation of pipeline components based on predefined metadata and templates.

Scope

The framework covers the following:

Data Extraction: Supports reading data from GCS and S3 in CSV, JSON, and Parquet formats.

Transformation:

Spark: Handles raw data loading and transformations.

dbt:

STG (Staging): Performs initial data cleaning and quality checks.

MART: Generates metrics and aggregates for analytics.

Loading into Snowflake: Data is loaded into RAW, STG, and MART layers.

Orchestration: Managed via Prefect, which handles task dependencies and workflow execution.

Limitations / Out of Scope

Real-time streaming pipelines are not supported; only batch ELT pipelines are handled.

Advanced monitoring or alerting outside Prefect’s capabilities is not included.

Any transformation logic not covered by Spark or dbt templates must be manually implemented.