import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from weather_lib import transform as t

ROOT = Path(__file__).resolve().parents[1]
INGESTED = datetime(2026, 11, 20, 11, 0, 0, tzinfo=timezone.utc)
SRC = "bronze/weather/realtime/london/2026/11/20/10/20261120T100500Z.json"


def good_payload():
    return {
        "data": {
            "time": "2026-11-20T10:05:00Z",
            "values": {
                "temperature": 8.5,
                "humidity": 80,
                "windSpeed": 4.2,
                "cloudCover": 100,
                "precipitationProbability": 10,
            },
        },
        "location": {
            "lat": 51.5,
            "lon": -0.12,
            "name": "London, England, United Kingdom",
            "type": "administrative",
        },
    }


def raw(payload) -> bytes:
    return json.dumps(payload).encode()


def test_columns_match_the_shared_schema_file():
    schema = json.loads((ROOT / "schemas" / "weather_gold.json").read_text())
    assert [f["name"] for f in schema] == t.COLUMNS


def test_real_sample_from_day_1_is_valid():
    sample = ROOT / "tests" / "sample_response.json"
    if not sample.exists():
        pytest.skip("no sample_response.json")
    row = t.flatten_record(json.loads(sample.read_text()), SRC, INGESTED, "London")
    assert row["location_name"]


def test_happy_path():
    row = t.flatten_record(good_payload(), SRC, INGESTED)
    assert row["event_time"] == "2026-11-20 10:05:00 UTC"
    assert row["ingested_at_utc"] == "2026-11-20 11:00:00 UTC"
    assert row["weather_humidity"] == 80.0
    assert row["source_object"] == SRC


@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: p.pop("data"),
        lambda p: p.__setitem__("data", []),
        lambda p: p.pop("location"),
        lambda p: p.__setitem__("location", "london"),
        lambda p: p["data"].pop("values"),
        lambda p: p["data"].__setitem__("values", [1, 2]),
        lambda p: p["data"].pop("time"),
        lambda p: p["data"].__setitem__("time", "yesterday-ish"),
    ],
)
def test_structure_failures(mutate):
    p = good_payload()
    mutate(p)
    with pytest.raises(t.ValidationError):
        t.flatten_record(p, SRC, INGESTED)


@pytest.mark.parametrize(
    "field, bad",
    [
        ("temperature", "12.5"),
        ("humidity", True),
        ("windSpeed", [1]),
        ("cloudCover", float("nan")),
        ("precipitationProbability", {"x": 1}),
    ],
)
def test_non_numeric_rejected(field, bad):
    p = good_payload()
    p["data"]["values"][field] = bad
    with pytest.raises(t.ValidationError):
        t.flatten_record(p, SRC, INGESTED)


@pytest.mark.parametrize(
    "field, lo, hi",
    [
        ("temperature", -90, 70),
        ("humidity", 0, 100),
        ("windSpeed", 0, 150),
        ("cloudCover", 0, 100),
        ("precipitationProbability", 0, 100),
    ],
)
def test_range_boundaries_are_inclusive(field, lo, hi):
    for ok in (lo, hi):
        p = good_payload()
        p["data"]["values"][field] = ok
        assert t.flatten_record(p, SRC, INGESTED)[f"weather_{field}"] == float(ok)

    for bad in (lo - 0.1, hi + 0.1):
        p = good_payload()
        p["data"]["values"][field] = bad
        with pytest.raises(t.ValidationError):
            t.flatten_record(p, SRC, INGESTED)


def test_missing_metrics_become_null_not_errors():
    p = good_payload()
    p["data"]["values"] = {"temperature": 5}
    row = t.flatten_record(p, SRC, INGESTED)
    assert row["weather_temperature"] == 5.0 and row["weather_humidity"] is None


def test_location_name_falls_back_to_path_slug():
    p = good_payload()
    del p["location"]["name"]
    assert t.flatten_record(p, SRC, INGESTED, "london")["location_name"] == "london"


def test_dedup_keeps_latest_file():
    a, b = good_payload(), good_payload()
    b["data"]["values"]["temperature"] = 9.9
    base = "bronze/weather/realtime/london/2026/11/20/10/"
    rows, rejected, dups = t.process_payloads(
        [(base + "a.json", raw(a)), (base + "b.json", raw(b))],
        INGESTED,
    )
    assert len(rows) == 1 and dups == 1 and not rejected
    assert rows[0]["weather_temperature"] == 9.9


def test_bad_files_are_rejected_not_fatal():
    base = "bronze/weather/realtime/london/2026/11/20/10/"
    rows, rejected, _ = t.process_payloads(
        [
            (base + "ok.json", raw(good_payload())),
            (base + "junk.json", b"{not json"),
            (base + "list.json", b"[1,2]"),
        ],
        INGESTED,
    )
    assert len(rows) == 1 and len(rejected) == 2


def test_everything_invalid_gives_no_rows():
    rows, rejected, _ = t.process_payloads([("x/y.json", b"nope")], INGESTED)
    assert rows == [] and len(rejected) == 1


def test_csv_header_and_blank_nulls():
    p = good_payload()
    p["data"]["values"] = {"temperature": 5}
    rows, _, _ = t.process_payloads([(SRC, raw(p))], INGESTED)
    lines = t.rows_to_csv(rows).splitlines()
    assert lines[0].split(",") == t.COLUMNS
    assert lines[1].endswith(",5.0,,,,")




def test_output_prefixes_mirror_the_source_layout():
    src = "bronze/weather/realtime/london/2026/11/20/10/"
    assert t.derive_output_prefix(src, "silver") == "silver/weather/realtime/london/2026/11/20/10/"
    assert t.derive_output_prefix(src, "rejected") == "rejected/weather/realtime/london/2026/11/20/10/"


@pytest.mark.parametrize("bad", ["silver/x/", "weather/realtime/", ""])
def test_output_prefix_refuses_non_bronze_sources(bad):
    with pytest.raises(ValueError):
        t.derive_output_prefix(bad, "silver")


def test_run_stamp_is_utc_and_sortable():
    assert t.run_stamp(INGESTED) == "20261120T110000Z"