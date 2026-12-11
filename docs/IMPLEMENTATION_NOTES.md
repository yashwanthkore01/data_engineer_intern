# Implementation notes and verification checklist

This repository was rebuilt from the supplied ZIP and the owner's clarifications. It is not a recovered copy of the original Azure workspace notebooks.

## Confirmed by project owner

- Azure Databricks was used.
- Unity Catalog catalog name: `yashcatalog`.
- Schemas created: `bronze`, `silver`, `gold`.
- Azure Data Factory was used to move data from an on-premises source to ADLS Gen2.
- A Self-hosted Integration Runtime and Copy activity were used (confirmed in the conversation).
- Databricks read the landed file from ADLS Gen2.
- Databricks notebooks used PySpark and SQL.
- Delta tables were used.
- Three notebooks: raw ingestion, aggregations, analysis/reporting.
- Decision Tree was not part of the completed internship project.
- DBFS usage is not confirmed and is not claimed.

## Reconstructed implementation choices — verify before publishing as exact historical work

- Table names in the notebooks (`train_schedule_raw`, `train_schedule_clean`, `train_summary`, `station_summary`).
- Exact ADF pipeline, linked-service, dataset, container, folder and file names.
- Exact ADLS Gen2 path and authentication method.
- Exact Silver-layer data-quality rules and null-handling policy (the owner confirmed duplicate removal, null handling, type conversion, train/station field cleaning, and arrival/departure time standardization, but the precise original expressions and thresholds are unavailable).
- Exact Gold aggregation definitions.
- Whether your original raw notebook wrote directly to Bronze Delta or used a different intermediate step.
- Whether the original aggregation notebook created the same train/station aggregates shown here.

## Before committing to a public GitHub repository

- Replace the ADLS path placeholder.
- Verify the transformations against your original notebooks and internship requirements.
- Remove any confidential company information.
- Confirm that you are permitted to publish the source dataset. The repository is public, so dataset permission matters.
- Do not include credentials, keys, secrets, or private endpoints.
