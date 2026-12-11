# Azure Data Factory → ADLS Gen2 ingestion notes

## Confirmed project flow

- Source: on-premises data source (owner confirmed SQL Server / on-prem source).
- Connectivity: Self-hosted Integration Runtime.
- Movement: Azure Data Factory Copy activity.
- Sink: Azure Data Lake Storage Gen2.
- Consumer: Azure Databricks reads the landed CSV from ADLS Gen2.

## Document your actual pipeline in the Azure portal

Capture the real values from your ADF workspace rather than inventing them:

1. Pipeline name.
2. Source linked service and source dataset.
3. Self-hosted Integration Runtime name.
4. Copy activity name.
5. Sink linked service and ADLS Gen2 container/folder.
6. File name and format settings.
7. Trigger type (manual, schedule, or event) if configured.
8. Monitoring result / successful run screenshot.

## Security

Do not export or commit linked-service secrets, storage keys, passwords, client secrets, or connection strings. If exporting ADF JSON, remove secret values and review the file before publishing.
