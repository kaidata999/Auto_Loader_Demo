# Databricks Auto Loader Demo – Incremental File Ingestion (Volume & S3)
 
A hands-on demo of **Databricks Auto Loader** (`cloudFiles`), which incrementally ingests CSV files into Delta tables in Unity Catalog. It covers two scenarios:
 
1. **Managed (internal) volume → Delta table** with an explicit schema
2. **External volume on Amazon S3 → Delta table** with schema inference and schema evolution
 
It also shows how to **inspect what Auto Loader has processed** (checkpoint state) and how to **check for duplicates** after ingestion.
 
---
 
## What Is Auto Loader?
 
Auto Loader is the `cloudFiles` source for Spark Structured Streaming. It watches a directory, **remembers which files it has already processed** (in the checkpoint), and loads only new files on each run. This gives **exactly-once** file ingestion without writing your own file-tracking logic.
 
```
 new CSV files ──▶ /Volumes/... or s3://...
                        │   readStream.format("cloudFiles")
                        ▼
                 Auto Loader ── checkpoint (offsets, commits, RocksDB file index)
                        │   writeStream.trigger(availableNow=True)
                        ▼
                 Delta table (Unity Catalog)
```
 
| Concept | In this demo |
|---|---|
| `readStream.format("cloudFiles")` | Defines the source. Nothing runs yet (lazy). |
| `writeStream ... .toTable()` | Defines the sink and **starts** the query (returns a `StreamingQuery`). |
| `checkpointLocation` | A **directory** with offset and commit logs plus a RocksDB index of processed files. It is scoped **per query / sink**, so a different stream with a new checkpoint re-reads the same files. |
| `trigger(availableNow=True)` | Processes all new files, then stops (incremental batch). Required on serverless compute, and cheap: no cluster keeps running. |
 
---
 
## Project Structure
 
```
Auto_Loader_Demo/
├── auto_loader/
│   └── Auto_Loader Demo.ipynb     # Databricks notebook (SQL + PySpark)
└── README.md
```
 
Unity Catalog objects created by the notebook:
 
```
autoloader_demo                      (catalog)
└── landing                          (schema)
    ├── customer_volume              (managed volume – source files, Scenario 1)
    ├── checkpoint_volume            (managed volume – checkpoints / schema locations)
    ├── s3_raw                       (external volume → s3://<your-bucket>/, Scenario 2)
    ├── customer                     (Delta table – Scenario 1 target)
    └── customer_s3                  (Delta table – Scenario 2 target)
```
 
---
 
## Scenario 1 – Managed Volume → Delta Table (explicit schema)
 
Source files are customer CSVs (`id, first_name, last_name, address, creation_date`) uploaded into `customer_volume`.
 
```python
df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .schema("id BIGINT, first_name STRING, last_name STRING, address STRING, creation_date STRING")
    .load("/Volumes/autoloader_demo/landing/customer_volume/")
)
 
(df.writeStream
   .option("checkpointLocation", "/Volumes/autoloader_demo/landing/checkpoint_volume/customer_bronze")
   .trigger(availableNow=True)
   .toTable("autoloader_demo.landing.customer"))
```
 
**To test incremental behavior:** upload a few files, run the stream, then upload more and run again. Only the new files are loaded.
 
**Inspect which files were processed:**
 
```sql
SELECT *
FROM cloud_files_state('/Volumes/autoloader_demo/landing/checkpoint_volume/customer_bronze');
```
 
It returns one row per discovered file, with `discovery_time` (when Auto Loader found the file) and `commit_time` (when it was committed to the table).
 
**Duplicate check** – Auto Loader guarantees each *file* is loaded once, but it does not deduplicate *records* across files:
 
```sql
WITH cte AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY first_name, last_name) AS rn
  FROM autoloader_demo.landing.customer
)
SELECT * FROM cte WHERE rn >= 2;
```
 
---
 
## Scenario 2 – External Volume on S3 → Delta Table (schema inference & evolution)
 
```sql
CREATE EXTERNAL VOLUME autoloader_demo.landing.s3_raw
LOCATION 's3://<your-bucket>/';
```
 
```python
checkpoint = "/Volumes/autoloader_demo/landing/checkpoint_volume/external_s3_demo"
 
df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", True)
    .option("cloudFiles.schemaLocation", checkpoint)        # stores inferred schema + its history
    .option("cloudFiles.inferColumnTypes", True)            # real types instead of all STRING
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load("/Volumes/autoloader_demo/landing/s3_raw/customers")
)
 
(df.writeStream
   .option("checkpointLocation", checkpoint)
   .trigger(availableNow=True)
   .toTable("autoloader_demo.landing.customer_s3"))
```
 
| Option | Why |
|---|---|
| `cloudFiles.schemaLocation` | Required when no schema is given. Auto Loader saves the inferred schema and later changes here, usually next to the checkpoint. |
| `cloudFiles.inferColumnTypes` | Without it, every CSV/JSON column is inferred as `STRING`. (`inferSchema` does not apply to Auto Loader.) |
| `cloudFiles.schemaEvolutionMode = addNewColumns` | When a file arrives with a new column, the stream stops once, updates the schema, and picks up the new column on restart. |
 
**S3 prerequisites:** a Unity Catalog **storage credential** (IAM role) and an **external location** covering the bucket must exist before you create the external volume. Managed volumes need no credentials.
 
---
 
## How to Run
 
1. Use a Databricks workspace with Unity Catalog (serverless or a UC-enabled cluster).
2. Import `auto_loader/Auto_Loader Demo.ipynb`.
3. Run the catalog, schema and volume cells.
4. **Scenario 1:** upload customer CSV files to `customer_volume` (Catalog Explorer → volume → *Upload*), then run the stream cells.
5. **Scenario 2:** set up the storage credential and external location, replace the bucket name, put CSVs under `customers/`, then run the cells.
6. Upload more files and re-run, to watch only new files load.
 
---
 
## Key Takeaways
 
- Auto Loader = Structured Streaming + `cloudFiles` source + checkpoint-based file tracking.
- `availableNow` makes streaming code behave like a **scheduled incremental batch**, which suits most landing / bronze ingestion.
- The **checkpoint is the state**. Deleting or changing it means files are re-ingested; reusing one checkpoint across different queries corrupts the state.
- Auto Loader handles **file-level** exactly-once. **Record-level** deduplication (e.g. `MERGE` on a business key) belongs in the next layer.
- Auto Loader reads **files**, not databases. For a source database you need something else, such as ADF / Lakeflow Connect, JDBC with a watermark, or CDC through Kafka.
- Comparable to Snowflake **Snowpipe**: both load new files incrementally, but Auto Loader is a Spark stream you control, while Snowpipe is a managed serverless `COPY`.
 
---
 
## Future Enhancements
 
- **Audit columns:** `_metadata.file_path`, `_metadata.file_modification_time` and `current_timestamp()` as `_ingested_at` for per-file lineage and row counts
- **Schema safety:** `cloudFiles.schemaHints` for key columns (e.g. `id BIGINT, creation_date DATE`) and `rescuedDataColumn` to keep malformed or unexpected values instead of dropping them
- **Throughput control:** `cloudFiles.maxFilesPerTrigger` / `maxBytesPerTrigger`, and `pathGlobFilter = "*.csv"` to skip non-data files
- **File notification mode** (S3 event notifications + SQS) instead of directory listing, for large buckets
- **Bronze → silver:** parse and validate (`try_cast` dates), then `foreachBatch` + Delta `MERGE` to deduplicate on `id`
- **Orchestration:** schedule as a Databricks Job (or Lakeflow Declarative Pipeline) with monitoring on `query.recentProgress`
 
---
 
## Tech Stack
 
`Databricks` · `Auto Loader (cloudFiles)` · `Spark Structured Streaming` · `PySpark` · `Delta Lake` · `Unity Catalog Volumes` · `Amazon S3`
 
