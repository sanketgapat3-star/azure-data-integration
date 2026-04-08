# azure-data-integration

**Azure Data Integration & Migration Platform** — ADF pipelines ingesting into Azure Synapse Analytics, Azure SQL DB, and Cosmos DB; GCP BigQuery migration via Dataflow/GCS; Terraform IaC for all infrastructure.

## Architecture

```
GCP BigQuery ──► GCS Staging ──► Azure Synapse Analytics
                                         │
Azure Service Bus ──► cosmosdb_ingest ──► Cosmos DB (EventsDB)
                                         │
ADF Pipelines ──────────────────────────► Azure SQL DB
```

## Files

| File | Description |
|---|---|
| `adf_pipeline_ingest.py` | Triggers & monitors ADF pipelines for Synapse, SQL DB, Cosmos DB ingestion |
| `gcp_bigquery_migration.py` | Exports BQ tables to GCS → loads into Azure Synapse via COPY INTO |
| `cosmosdb_ingest.py` | Service Bus consumer → transforms events → upserts into Cosmos DB |
| `main.tf` | Terraform IaC — provisions all Azure resources |

## Setup

```bash
pip install azure-identity azure-mgmt-datafactory azure-servicebus \
            azure-cosmos google-cloud-bigquery google-cloud-storage pyodbc
```

```bash
terraform init && terraform plan && terraform apply
```

## Tech Stack
- **Azure:** ADF · Synapse Analytics · SQL DB · Cosmos DB · Service Bus
- **GCP:** BigQuery · GCS · Dataflow
- **IaC:** Terraform
- **Auth:** Azure Managed Identity / DefaultAzureCredential
