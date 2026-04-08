"""
gcp_bigquery_migration.py
GCP BigQuery → Azure Synapse Migration via Dataflow + GCS staging
Exports BQ tables to GCS, then loads into Azure Synapse Analytics via PolyBase/COPY.
Author: Sanket Gapat
"""

import logging
from google.cloud import bigquery, storage
from azure.identity import DefaultAzureCredential
from azure.synapse.artifacts import ArtifactsClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
GCP_PROJECT      = "your-gcp-project"
GCP_DATASET      = "analytics"
GCS_STAGING_URI  = "gs://your-staging-bucket/bq-exports"

AZURE_SYNAPSE_URL = "https://your-synapse-workspace.dev.azuresynapse.net"
AZURE_SYNAPSE_DB  = "DataWarehouse"

MIGRATION_TABLES = [
    {"bq_table": "user_events",    "synapse_table": "stg.user_events"},
    {"bq_table": "transactions",   "synapse_table": "stg.transactions"},
    {"bq_table": "product_catalog","synapse_table": "stg.product_catalog"},
]
# ─────────────────────────────────────────────────────────────────────────────


def export_bq_to_gcs(table_name: str) -> str:
    """Export a BigQuery table to GCS as Parquet."""
    bq_client  = bigquery.Client(project=GCP_PROJECT)
    gcs_uri    = f"{GCS_STAGING_URI}/{table_name}/*.parquet"
    bq_ref     = f"{GCP_PROJECT}.{GCP_DATASET}.{table_name}"

    job_config = bigquery.ExtractJobConfig(
        destination_format=bigquery.DestinationFormat.PARQUET,
        compression=bigquery.Compression.SNAPPY,
    )
    job = bq_client.extract_table(bq_ref, gcs_uri, job_config=job_config)
    job.result()

    logger.info(f"Exported {bq_ref} → {gcs_uri}")
    return gcs_uri


def list_gcs_files(gcs_uri: str) -> list:
    """List exported Parquet files in GCS staging path."""
    storage_client = storage.Client()
    bucket_name    = gcs_uri.split("/")[2]
    prefix         = "/".join(gcs_uri.split("/")[3:]).replace("/*.parquet", "")
    bucket         = storage_client.bucket(bucket_name)
    blobs          = list(bucket.list_blobs(prefix=prefix))
    logger.info(f"Found {len(blobs)} file(s) in {gcs_uri}")
    return [f"gs://{bucket_name}/{b.name}" for b in blobs if b.name.endswith(".parquet")]


def load_gcs_to_synapse(gcs_uri: str, synapse_table: str):
    """
    Load GCS Parquet files into Azure Synapse using COPY INTO statement.
    In production, use Synapse Spark pool or ADF for cross-cloud load.
    """
    import pyodbc
    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server=your-synapse-sql.sql.azuresynapse.net;"
        f"Database={AZURE_SYNAPSE_DB};"
        "Authentication=ActiveDirectoryDefault;"
    )
    copy_sql = f"""
        COPY INTO {synapse_table}
        FROM '{gcs_uri}'
        WITH (
            FILE_TYPE = 'PARQUET',
            CREDENTIAL = (IDENTITY = 'Managed Identity')
        );
    """
    with pyodbc.connect(conn_str) as conn:
        cursor = conn.cursor()
        cursor.execute(copy_sql)
        conn.commit()
    logger.info(f"Loaded {gcs_uri} → Synapse table: {synapse_table}")


def validate_row_counts(table_name: str, synapse_table: str) -> dict:
    """Compare row counts between BQ source and Synapse target."""
    bq_client = bigquery.Client(project=GCP_PROJECT)
    bq_query  = f"SELECT COUNT(*) as cnt FROM `{GCP_PROJECT}.{GCP_DATASET}.{table_name}`"
    bq_count  = list(bq_client.query(bq_query).result())[0]["cnt"]

    import pyodbc
    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        "Server=your-synapse-sql.sql.azuresynapse.net;"
        f"Database={AZURE_SYNAPSE_DB};"
        "Authentication=ActiveDirectoryDefault;"
    )
    with pyodbc.connect(conn_str) as conn:
        cursor = conn.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {synapse_table}")
        synapse_count = cursor.fetchone()[0]

    match  = bq_count == synapse_count
    result = {"bq": bq_count, "synapse": synapse_count, "match": match}
    logger.info(f"Validation for {table_name}: {result}")
    return result


def run_migration():
    validation_results = {}

    for entry in MIGRATION_TABLES:
        bq_table      = entry["bq_table"]
        synapse_table = entry["synapse_table"]
        logger.info(f"─── Migrating: {bq_table} → {synapse_table} ───")

        try:
            gcs_uri = export_bq_to_gcs(bq_table)
            load_gcs_to_synapse(gcs_uri, synapse_table)
            validation_results[bq_table] = validate_row_counts(bq_table, synapse_table)
        except Exception as exc:
            logger.exception(f"Migration failed for {bq_table}: {exc}")
            validation_results[bq_table] = {"error": str(exc)}

    logger.info("──────────────── Validation Summary ────────────────")
    for table, result in validation_results.items():
        logger.info(f"  {table}: {result}")


if __name__ == "__main__":
    run_migration()
