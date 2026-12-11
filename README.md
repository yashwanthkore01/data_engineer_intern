# Train Schedule Data Engineering — Azure Data Factory, ADLS Gen2 & Azure Databricks

## Project overview

This repository documents the train-schedule data engineering workflow described by the project owner:

- On-premises source data was ingested using **Azure Data Factory (ADF)** and a **Self-hosted Integration Runtime**.
- ADF Copy activity moved the source data to **Azure Data Lake Storage Gen2 (ADLS Gen2)**.
- **Azure Databricks** read the file from ADLS Gen2 using PySpark.
- The Databricks workspace used the Unity Catalog catalog **`yashcatalog`** with **Bronze**, **Silver**, and **Gold** schemas.
- The processing and reporting work was organized into three notebooks: raw ingestion, aggregations, and analysis/reporting.
- Delta tables and both PySpark and SQL were used.

> Accuracy note: The three notebooks in this repository are a reconstructed, documented implementation based on the owner's confirmed tools and workflow plus the supplied train-schedule dataset. The exact original notebook source, actual ADLS path, ADF pipeline JSON, and all original transformation expressions were not supplied. Replace the configuration placeholders and adjust business rules to match the workspace implementation before claiming every code cell is an exact copy of the original internship work.

## Architecture

```text
On-premises source
       |
       v
Azure Data Factory
(Self-hosted Integration Runtime + Copy activity)
       |
       v
ADLS Gen2 (CSV landing file)
       |
       v
Azure Databricks / PySpark + SQL
       |
       +--> yashcatalog.bronze  (raw Delta table)
       |
       +--> yashcatalog.silver  (cleaned / typed Delta table)
       |
       +--> yashcatalog.gold    (train and station aggregates)
                         |
                         v
                 Analysis & reporting
```

## Medallion layers

| Layer | Schema | Table(s) in this starter project | Purpose |
|---|---|---|---|
| Bronze | `yashcatalog.bronze` | `train_schedule_raw` | Preserve source records read from ADLS Gen2 |
| Silver | `yashcatalog.silver` | `train_schedule_clean` | Basic type standardization, trimming, exact duplicate removal, key checks |
| Gold | `yashcatalog.gold` | `train_summary`, `station_summary` | Train-level and station-level analytical aggregates |

## Databricks notebooks

The `notebooks/` folder contains Databricks source `.py` notebooks (with `# COMMAND ----------` cell separators) and `.ipynb` interchange exports:

1. `01_Raw_Ingestion_Bronze` — reads the ADF-landed CSV from ADLS Gen2, inspects the raw data, creates the catalog schemas, and writes the Bronze Delta table.
2. `02_PySpark_Transformations_Aggregations` — reads Bronze, creates the Silver Delta table, performs PySpark transformations and writes Gold train/station aggregates.
3. `03_Analysis_Reporting` — uses PySpark and Spark SQL to query Gold tables and display analytical summaries.

## Dataset

The supplied source CSV is retained at `data/Dataset1_raw.csv`.

Source file facts verified from the supplied CSV:
- 186,074 records
- 12 columns
- Columns: `SN`, `Train_No`, `Station_Code`, `1A`, `2A`, `3A`, `SL`, `Station_Name`, `Route_Number`, `Arrival_time`, `Departure_Time`, `Distance`
- 11,113 distinct train numbers
- 8,147 distinct station codes

The source dataset is included as a reference/sample input. In the actual Azure workflow, the file was transferred from the on-premises source to ADLS Gen2 by ADF before Databricks read it.

## Configuration required before running

In Notebook 01, replace:

```python
source_file_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/<folder>/Dataset1_raw.csv"
```

with the actual ADLS Gen2 path used in your Azure environment.

Authentication should be configured securely in Azure (for example, through the workspace's approved identity/credential setup). Do not hard-code account keys, client secrets, or passwords in notebooks or Git.

The notebooks assume:
- Unity Catalog is enabled and the user has permissions to create/use schemas and tables in `yashcatalog`.
- The ADLS Gen2 credential / external location / storage access is already configured for the Databricks workspace.
- The source file is CSV with a header row and the columns listed above.

## ADF → ADLS Gen2 handoff

The `adf/ADF_INGESTION_NOTES.md` file records the confirmed ADF flow and provides a checklist for documenting the pipeline. No fabricated export of your actual ADF pipeline is included because the original ADF JSON was not provided.

## Important scope boundaries

- The previous ZIP contained Pandas scripts, Jupyter analysis and a Decision Tree model. You confirmed that these do **not** represent the work you completed in this internship. They have therefore been excluded from this rebuilt project.

You confirmed that your Silver-layer work included duplicate removal, null handling, data-type conversion, cleaning train numbers and station names, and standardizing arrival/departure times. The reconstructed Silver notebook includes representative implementations of these steps; exact thresholds and business rules from the original workspace are unavailable.
- No DBFS usage is claimed. You confirmed that Databricks read the file from ADLS Gen2; DBFS is not required to describe that flow.
- No machine-learning model or Decision Tree is included.
- No model metrics from the old ZIP are presented as results of this Azure Databricks project.

## Suggested repository layout

```text
TrainSchedule_Azure_Databricks_Project/
├── README.md
├── data/
│   └── Dataset1_raw.csv
├── notebooks/
│   ├── 01_Raw_Ingestion_Bronze.py
│   ├── 01_Raw_Ingestion_Bronze.ipynb
│   ├── 02_PySpark_Transformations_Aggregations.py
│   ├── 02_PySpark_Transformations_Aggregations.ipynb
│   ├── 03_Analysis_Reporting.py
│   └── 03_Analysis_Reporting.ipynb
├── adf/
│   └── ADF_INGESTION_NOTES.md
└── docs/
    ├── DATA_DICTIONARY.md
    └── IMPLEMENTATION_NOTES.md
```

## Importing into Azure Databricks

You can import either:
- `.py` Databricks source notebooks, or
- `.ipynb` notebooks through the Databricks workspace import interface.

Review the source path and permissions first. Run Notebook 01, then Notebook 02, then Notebook 03.
