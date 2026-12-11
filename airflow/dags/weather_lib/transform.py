"""Pure-Python transform logic. No Airflow imports, so it is trivially testable."""
from __future__ import annotations

import csv
import io
import json
import re
from datetime import datetime, timezone

COLUMNS = [
    "source_object",
    "event_time",
    "location_name",
    "location_lat",
    "location_lon",
    "location_type",
    "ingested_at_utc",
    "weather_temperature",
    "weather_humidity",
    "weather_windSpeed",
    "weather_cloudCover",
    "weather_precipitationProbability",
]

# (min, max), both inclusive
METRIC_RANGES = {
    "temperature": (-90, 70),
    "humidity": (0, 100),
    "windSpeed": (0, 150),
    "cloudCover": (0, 100),
    "precipitationProbability": (0, 100),
}

_LOC_RE = re.compile(r"bronze/weather/realtime/([^/]+)/")


class ValidationError(ValueError):
    """One record failed validation. str(exc) is the human-readable reason."""


def _is_number(value) -> bool:
    # bool is a subclass of int in Python, so True would sneak through as "numeric".
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _fmt_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _parse_time(raw) -> datetime:
    if not isinstance(raw, str):
        raise ValidationError("data.time missing or not a string")
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        raise ValidationError(f"data.time is not ISO-8601: {raw!r}") from None
    if dt.tzinfo is None:  # assumption: naive timestamps are UTC (documented in README)
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def location_from_path(path: str) -> str | None:
    m = _LOC_RE.search(path)
    return m.group(1) if m else None


def flatten_record(
    payload,
    source_object: str,
    ingested_at: datetime,
    fallback_location: str | None = None,
) -> dict:
    """Validate one parsed JSON payload and flatten it into one output row."""
    if not isinstance(payload, dict):
        raise ValidationError("payload is not a JSON object")

    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValidationError("'data' missing or not an object")

    location = payload.get("location")
    if not isinstance(location, dict):
        raise ValidationError("'location' missing or not an object")

    values = data.get("values")
    if not isinstance(values, dict):
        raise ValidationError("'data.values' missing or not an object")

    event_time = _parse_time(data.get("time"))

    name = location.get("name") or fallback_location
    if not name:
        raise ValidationError("location name missing and no fallback available")

    row = {
        "source_object": source_object,
        "event_time": _fmt_ts(event_time),
        "location_name": name,
        "location_lat": float(location["lat"]) if _is_number(location.get("lat")) else None,
        "location_lon": float(location["lon"]) if _is_number(location.get("lon")) else None,
        "location_type": location.get("type") if isinstance(location.get("type"), str) else None,
        "ingested_at_utc": _fmt_ts(ingested_at),
    }

    for field, (lo, hi) in METRIC_RANGES.items():
        value = values.get(field)
        if value is None:  # absent or JSON null -> optional column stays empty
            row[f"weather_{field}"] = None
            continue
        if not _is_number(value):
            raise ValidationError(f"{field} is not numeric: {value!r}")
        if not (lo <= value <= hi):  # written this way so NaN fails too
            raise ValidationError(f"{field}={value} outside {lo}..{hi}")
        row[f"weather_{field}"] = float(value)

    return row


def process_payloads(items, ingested_at: datetime):
    """items: iterable of (source_object, raw_bytes).
    Returns (rows, rejected, duplicates_removed). Bad files are rejected, never fatal.
    """
    by_key: dict[tuple[str, str], dict] = {}
    rejected: list[dict] = []
    valid = 0

    for source_object, raw in sorted(items, key=lambda item: item[0]):
        try:
            payload = json.loads(raw)
        except ValueError as exc:  # JSONDecodeError and UnicodeDecodeError
            rejected.append(
                {"source_object": source_object, "reason": f"invalid JSON ({type(exc).__name__})"}
            )
            continue

        try:
            row = flatten_record(
                payload,
                source_object,
                ingested_at,
                location_from_path(source_object),
            )
        except ValidationError as exc:
            rejected.append({"source_object": source_object, "reason": str(exc)})
            continue

        valid += 1
        by_key[(row["location_name"], row["event_time"])] = row  # later file wins

    rows = sorted(by_key.values(), key=lambda r: (r["location_name"], r["event_time"]))
    return rows, rejected, valid - len(rows)


def rows_to_csv(rows) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()




def run_stamp(dt: datetime) -> str:
    """20261120T110000Z, used in output file names."""
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def derive_output_prefix(source_prefix: str, layer: str) -> str:
    """bronze/weather/realtime/london/2026/11/20/10/ -> silver/weather/.../10/"""
    if layer not in ("silver", "rejected"):
        raise ValueError(f"unknown layer {layer!r}")
    if not source_prefix.startswith("bronze/"):
        raise ValueError(f"source prefix must start with bronze/, got {source_prefix!r}")
    if not source_prefix.endswith("/"):
        source_prefix += "/"
    return f"{layer}/{source_prefix[len('bronze/'):]}"