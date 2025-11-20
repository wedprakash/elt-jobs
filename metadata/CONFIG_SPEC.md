# CONFIG_SPEC.md -- ETL Pipeline Configuration Specification

This document describes the JSON-based configuration format used for
defining Spark ingestion jobs in the ETL framework.\
Each configuration file controls **Spark settings**, **input data
format**, **schema**, and **Snowflake output behavior**.

------------------------------------------------------------------------

# **1. Overview**

A configuration file contains three main sections:

  Section   Purpose
  --------- ----------------------------------------------------
  `spark`   Defines Spark application name and runtime configs
  `data`    Defines how to read input data
  `sink`    Defines where and how to write processed data

Example file:

``` json
{
  "name": "raw_yellow_tripdata",
  "spark": { ... },
  "data": { ... },
  "sink": { ... }
}
```

------------------------------------------------------------------------

# **2. Spark Configuration**

## **2.1 `app_name`**

Human-readable Spark job name.

``` json
"app_name": "ingest_yellow_tripdata"
```

## **2.2 `configs`**

A dictionary of Spark configurations applied directly using:

``` python
SparkSession.builder.config(key, value)
```

Rules: - Keys must be valid Spark configuration keys. - Values must be
strings. - Used for S3/GCS/Snowflake & session-level config.

Example:

``` json
"configs": {
  "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
  "spark.hadoop.fs.s3a.path.style.access": "true",
  "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
}
```

------------------------------------------------------------------------

# **3. Input Data Configuration (`data`)**

The `data` section defines how input files should be read.

## **3.1 `format`**

Supported formats: - `csv` - `json` - `parquet`

``` json
"format": "csv"
```

## **3.2 `input_path`**

Path to raw input files.

Supports: - GCS (`gs://`) - S3 (`s3://`) - Local filesystem

``` json
"input_path": "gs://etl-pipeline-trip-data/raw/"
```

## **3.3 `options`**

Options passed to:

``` python
spark.read.option(key, value)
```

Rules: - All values must be strings. - Must match format type.

Example:

``` json
"options": {
  "header": "true",
  "inferSchema": "false",
  "delimiter": ","
}
```

## **3.4 `schema`**

Explicit schema provided using Spark-compatible types.

### Allowed types:

-   `string`
-   `integer`
-   `double`
-   `timestamp`
-   `long`
-   `boolean`

Example:

``` json
"schema": {
  "fields": [
    { "name": "vendor_id", "type": "string" },
    { "name": "pickup_datetime", "type": "timestamp" }
  ]
}
```

------------------------------------------------------------------------

# **4. Sink Configuration (`sink`)**

Defines the output destination for transformed data.

Currently supported sink: **Snowflake**

``` json
"sink": {
  "snowflake": { ... }
}
```

------------------------------------------------------------------------

# **4.1 Snowflake Credentials (`secret_name`)**

Path to credentials stored in **Google Secret Manager**.

``` json
"secret_name": "projects/<project>/secrets/snowflake-creds/versions/latest"
```

Rules: - Must be a valid Secret Manager resource path. - The ETL
framework loads and merges these into Snowflake connector options.

------------------------------------------------------------------------

# **4.2 Output Configuration (`output`)**

Controls how Spark writes to Snowflake.

Example:

``` json
"output": {
  "format": "snowflake",
  "partition_count": 4,
  "mode": "overwrite",
  "options": {
    "dbtable": "YELLOW_TAXI"
  }
}
```

### **4.2.1 `format`**

Must always be `"snowflake"`.

### **4.2.2 `partition_count`**

Applied using:

``` python
df.repartition(partition_count)
```

### **4.2.3 `mode`**

Valid write modes: - `overwrite` - `append` - `ignore` - `error`

### **4.2.4 `options`**

Dynamic Snowflake write options passed via:

``` python
.write.format("snowflake").options(**options)
```

Supported keys include: - `dbtable` (required) - `schema` (optional) -
`database` (optional) - Any additional Snowflake connector options

------------------------------------------------------------------------

# **5. Rules & Best Practices**

### **General Rules**

-   All keys must be lowercase with underscores.
-   Only strings, numbers, lists, and objects allowed.
-   No Python objects or comments allowed.

### **Input Data Rules**

-   Schema field types must match Spark SQL types.
-   Options must match the input data format.

### **Snowflake Rules**

-   `dbtable` is mandatory.
-   Credentials must only be loaded from Secret Manager.
-   Any Snowflake connector property can be added dynamically.

### **Extensibility**

This structure allows new sinks to be added later:

``` json
"sink": {
  "bigquery": { ... },
  "snowflake": { ... }
}
```

------------------------------------------------------------------------
