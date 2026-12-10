"""Weather silver processing: bronze JSON -> validated silver CSV -> BigQuery gold."""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.sdk import Param, dag, task
from weather_lib import transform

log = logging.getLogger(__name__)

# Fail fast at import time if config is missing (appears under "Import Errors")
BUCKET = os.environ["WEATHER_BUCKET"]
SA_EMAIL = os.environ["AIRFLOW_SA_EMAIL"]
PROJECT = os.environ["GCP_PROJECT_ID"]
DATASET = os.environ["BQ_DATASET"]
TABLE = os.environ["BQ_TABLE"]
BQ_LOCATION = os.environ["BQ_LOCATION"]
GOLD_TABLE = f"{PROJECT}.{DATASET}.{TABLE}"

# The SAME schema file Terraform uses: no copy-paste drift
SCHEMA_FIELDS = json.loads(Path("/opt/airflow/schemas/weather_gold.json").read_text())

_GS_URI = re.compile(r"^gs://([^/]+)/(.*)$")


def _hook() -> GCSHook:
    return GCSHook(gcp_conn_id="google_cloud_default", impersonation_chain=SA_EMAIL)


@dag(
    dag_id="weather_silver_processing",
    description="Bronze JSON -> validated silver CSV -> BigQuery gold",
    schedule=None,  # manual. Hourly would be e.g. "5 * * * *"
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    params={
        "source_path": Param(
            None,
            type=["null", "string"],
            description="Optional GCS prefix under bronze/, e.g. bronze/weather/realtime/london/2026/11/20/10/",
        ),
        "location_slug": Param(
            "london",
            type="string",
            description="Used only when source_path is empty",
        ),
    },
    tags=["weather", "de-project"],
)
def weather_silver_processing():
    @task
    def resolve_source(params: dict) -> str:
        source = (params.get("source_path") or "").strip()
        if source:
            m = _GS_URI.match(source)
            if m:
                if m.group(1) != BUCKET:
                    raise AirflowFailException(f"Wrong bucket: {m.group(1)!r}")
                source = m.group(2)
            if not source.startswith("bronze/"):
                raise AirflowFailException(f"source_path must be under bronze/, got {source!r}")
            prefix = source
        else:
            hour = (
                datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
                - timedelta(hours=1)
            )
            prefix = f"bronze/weather/realtime/{params['location_slug']}/{hour:%Y/%m/%d/%H}/"

        if not prefix.endswith("/"):
            prefix += "/"
        log.info("Processing gs://%s/%s", BUCKET, prefix)
        return prefix

    @task
    def list_inputs(prefix: str) -> list[str]:
        names = [n for n in _hook().list(BUCKET, prefix=prefix) if n.endswith(".json")]
        if not names:
            raise AirflowFailException(f"No .json files under gs://{BUCKET}/{prefix}")
        log.info("Found %d JSON files", len(names))
        return sorted(names)

    @task(multiple_outputs=True)
    def transform_validate_write(objects: list[str], prefix: str) -> dict:
        hook = _hook()
        ingested_at = datetime.now(timezone.utc)
        stamp = transform.run_stamp(ingested_at)

        items = [(n, hook.download(bucket_name=BUCKET, object_name=n)) for n in objects]
        rows, rejected, dups = transform.process_payloads(items, ingested_at)

        for r in rejected:
            log.warning("REJECTED %s: %s", r["source_object"], r["reason"])
        log.info(
            "files=%d valid_rows=%d rejected=%d duplicates_removed=%d",
            len(objects),
            len(rows),
            len(rejected),
            dups,
        )

        # Validate EVERYTHING before writing anything downstream
        if not rows:
            raise AirflowFailException("No valid records remain after validation")

        silver_object = f"{transform.derive_output_prefix(prefix, 'silver')}{stamp}.csv"
        hook.upload(
            bucket_name=BUCKET,
            object_name=silver_object,
            data=transform.rows_to_csv(rows),
            mime_type="text/csv",
        )
        log.info("Wrote gs://%s/%s", BUCKET, silver_object)

        rejected_object = None
        if rejected:
            rejected_object = f"{transform.derive_output_prefix(prefix, 'rejected')}{stamp}.json"
            hook.upload(
                bucket_name=BUCKET,
                object_name=rejected_object,
                data=json.dumps(rejected, indent=2),
                mime_type="application/json",
            )
            log.warning(
                "Wrote %d rejected records to gs://%s/%s",
                len(rejected),
                BUCKET,
                rejected_object,
            )

        return {
            "silver_object": silver_object,
            "rejected_object": rejected_object,
            "files": len(objects),
            "rows": len(rows),
            "rejected": len(rejected),
            "duplicates": dups,
        }

    prefix = resolve_source()
    objects = list_inputs(prefix)
    silver = transform_validate_write(objects, prefix)

    # Idempotency: remove rows previously loaded from this same bronze prefix
    delete_prior_rows = BigQueryInsertJobOperator(
        task_id="delete_prior_rows_for_prefix",
        project_id=PROJECT,
        location=BQ_LOCATION,
        gcp_conn_id="google_cloud_default",
        impersonation_chain=SA_EMAIL,
        configuration={
            "query": {
                "query": f"DELETE FROM `{GOLD_TABLE}` WHERE STARTS_WITH(source_object, @prefix)",
                "useLegacySql": False,
                "queryParameters": [
                    {
                        "name": "prefix",
                        "parameterType": {"type": "STRING"},
                        "parameterValue": {"value": prefix},
                    }
                ],
            }
        },
    )

    load_to_bigquery = GCSToBigQueryOperator(
        task_id="load_to_bigquery",
        bucket=BUCKET,
        source_objects=[silver["silver_object"]],
        destination_project_dataset_table=GOLD_TABLE,
        source_format="CSV",
        skip_leading_rows=1,
        schema_fields=SCHEMA_FIELDS,
        autodetect=False,
        max_bad_records=0,
        write_disposition="WRITE_APPEND",
        create_disposition="CREATE_NEVER",
        project_id=PROJECT,
        location=BQ_LOCATION,
        gcp_conn_id="google_cloud_default",
        impersonation_chain=SA_EMAIL,
    )

    silver >> delete_prior_rows >> load_to_bigquery


weather_silver_processing()