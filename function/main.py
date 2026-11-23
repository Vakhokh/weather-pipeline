import logging
import os
import re
from datetime import datetime, timezone
import functions_framework
import requests
from google.cloud import storage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

API_URL = "https://api.tomorrow.io/v4/weather/realtime"

def _slug(value: str) -> str:
    """'New York' -> 'new-york' (safe for object names)."""
    return re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")

@functions_framework.http
def ingest(request):
    bucket_name = os.environ["BUCKET_NAME"]
    location = os.environ["WEATHER_LOCATION"]
    api_key = os.environ["TOMORROW_API_KEY"]

    # 1) Call the API
    try:
        resp = requests.get(
            API_URL,
            params={"location": location, "apikey": api_key},
            timeout=20,
        )
    except requests.RequestException as exc:
        # Log only the error TYPE. The exception text can contain the URL, and the URL contains the key.
        logger.error("Weather API request failed: %s", type(exc).__name__)
        return {"status": "error", "reason": "request_failed"}, 502

    if resp.status_code != 200:
        logger.error("Weather API returned HTTP %s", resp.status_code)
        return {"status": "error", "reason": f"upstream_{resp.status_code}"}, 502

    # 2) Build the object path (always UTC)
    now = datetime.now(timezone.utc)
    object_name = (
        f"bronze/weather/realtime/{_slug(location)}/"
        f"{now:%Y/%m/%d/%H}/{now:%Y%m%dT%H%M%SZ}.json"
    )

    # 3) Store the raw bytes, untouched
    storage.Client().bucket(bucket_name).blob(object_name).upload_from_string(
        resp.content, content_type="application/json"
    )

    logger.info("Wrote gs://%s/%s", bucket_name, object_name)
    return {"status": "ok", "object": object_name}, 200