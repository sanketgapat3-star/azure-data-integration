"""
adf_pipeline_ingest.py
Azure Data Factory Pipeline Trigger & Monitor
Triggers ADF pipelines to ingest data into Azure Synapse, SQL DB, and Cosmos DB.
Author: Sanket Gapat
"""

import time
import logging
from azure.identity import DefaultAzureCredential
from azure.mgmt.datafactory import DataFactoryManagementClient
from azure.mgmt.datafactory.models import RunFilterParameters
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
SUBSCRIPTION_ID = "YOUR_SUBSCRIPTION_ID"
RESOURCE_GROUP  = "rg-data-integration"
FACTORY_NAME    = "adf-sanket-integration"

PIPELINES = {
    "ingest_to_synapse":   "PL_IngestToSynapse",
    "ingest_to_sqldb":     "PL_IngestToSQLDB",
    "ingest_to_cosmosdb":  "PL_IngestToCosmosDB",
}

PIPELINE_PARAMS = {
    "PL_IngestToSynapse":  {"source_table": "sales_raw",   "load_type": "incremental"},
    "PL_IngestToSQLDB":    {"source_table": "customers",   "load_type": "full"},
    "PL_IngestToCosmosDB": {"source_collection": "events", "load_type": "incremental"},
}
# ─────────────────────────────────────────────────────────────────────────────


def get_adf_client() -> DataFactoryManagementClient:
    credential = DefaultAzureCredential()
    return DataFactoryManagementClient(credential, SUBSCRIPTION_ID)


def trigger_pipeline(client: DataFactoryManagementClient, pipeline_name: str) -> str:
    params = PIPELINE_PARAMS.get(pipeline_name, {})
    run = client.pipelines.create_run(
        RESOURCE_GROUP, FACTORY_NAME, pipeline_name,
        parameters=params
    )
    logger.info(f"Triggered pipeline '{pipeline_name}' → run_id: {run.run_id}")
    return run.run_id


def wait_for_pipeline(client: DataFactoryManagementClient, run_id: str,
                      timeout_sec: int = 600, poll_sec: int = 15) -> str:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        run = client.pipeline_runs.get(RESOURCE_GROUP, FACTORY_NAME, run_id)
        status = run.status
        logger.info(f"run_id={run_id} status={status}")
        if status in ("Succeeded", "Failed", "Cancelled"):
            return status
        time.sleep(poll_sec)
    raise TimeoutError(f"Pipeline run {run_id} did not finish within {timeout_sec}s")


def get_activity_runs(client: DataFactoryManagementClient, run_id: str) -> list:
    now   = datetime.now(timezone.utc)
    start = datetime(now.year, now.month, now.day, tzinfo=timezone.utc)
    filt  = RunFilterParameters(last_updated_after=start, last_updated_before=now)
    runs  = client.activity_runs.query_by_pipeline_run(
        RESOURCE_GROUP, FACTORY_NAME, run_id, filt
    )
    return runs.value


def run_all_pipelines():
    client  = get_adf_client()
    results = {}

    for label, pipeline_name in PIPELINES.items():
        logger.info(f"─── Starting: {label} ({pipeline_name}) ───")
        try:
            run_id = trigger_pipeline(client, pipeline_name)
            status = wait_for_pipeline(client, run_id)
            results[pipeline_name] = status

            if status == "Succeeded":
                activities = get_activity_runs(client, run_id)
                for act in activities:
                    logger.info(f"  Activity: {act.activity_name} → {act.status}")
            else:
                logger.error(f"Pipeline '{pipeline_name}' ended with status: {status}")

        except Exception as exc:
            logger.exception(f"Error running pipeline '{pipeline_name}': {exc}")
            results[pipeline_name] = "Error"

    logger.info("──────────────── Summary ────────────────")
    for name, status in results.items():
        logger.info(f"  {name:<35} {status}")

    return results


if __name__ == "__main__":
    run_all_pipelines()
