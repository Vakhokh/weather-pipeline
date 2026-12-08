"""Weather silver processing. Day 4: resolve -> list -> transform/validate (no writes yet)."""
from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowFailException
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.sdk import Param, dag, task
from weather_lib import transform

log = logging.getLogger(__name__)

# Fail fast at import time if config is missing (shows up under "Import Errors" in the UI)
BUCKET = os.environ["WEATHER_BUCKET"]
SA_EMAIL = os.environ["AIRFLOW_SA_EMAIL"]

_GS_URI = re.compile(r"^gs://([^/]+)/(.*)$")


def _hook() -> GCSHook:
    return GCSHook(gcp_conn_id="google_cloud_default", impersonation_chain=SA_EMAIL)


@dag(
    dag_id="weather_silver_processing",  # no spaces: Airflow IDs can't contain them
    description="Bronze JSON -> validated silver CSV -> BigQuery gold",
    schedule=None,  # manual; hourly would be e.g. "5 * * * *"
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={
        "source_path": Param(
            None,
            type=["null", "string"],
            description="Optional GCS prefix under bronze/, e.g. bronze/weather/realtime/london/2026/11/30/14/",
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
                datetime.now(timezone.utc)
                .replace(minute=0, second=0, microsecond=0)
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

    @task
    def transform_validate(objects: list[str]) -> dict:
        hook = _hook()
        ingested_at = datetime.now(timezone.utc)
        items = [
            (name, hook.download(bucket_name=BUCKET, object_name=name))
            for name in objects
        ]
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
        if not rows:
            raise AirflowFailException("No valid records remain after validation")
        # XCom carries small facts, never the data itself
        return {
            "files": len(objects),
            "rows": len(rows),
            "rejected": len(rejected),
            "duplicates": dups,
        }

    transform_validate(list_inputs(resolve_source()))


weather_silver_processing()