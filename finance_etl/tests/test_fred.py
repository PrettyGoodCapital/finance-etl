from __future__ import annotations

import gzip
import json
from datetime import date

from ccflow import Flow
from ccflow_etl import DatasetDefinition, LocalFileOutput
from ccflow_http import HTTPRequestContext, HTTPResult, safe_request_dump
from pydantic import Field

from finance_etl.providers.fred import FREDCaptureModel, FREDHTTPModel, FREDObservationsCheckModel, FREDObservationsModel


def test_fred_http_model_adds_json_format_and_redacted_api_key(monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "fred-secret")

    request = FREDHTTPModel().build_request(HTTPRequestContext(path="/fred/series", query={"series_id": "DGS10"}))
    dumped = json.dumps(safe_request_dump(request))

    assert request.params == {"series_id": "DGS10", "file_type": "json", "api_key": "fred-secret"}
    assert "fred-secret" not in dumped


class FakeFRED(FREDHTTPModel):
    pages: dict = Field(default_factory=dict)
    vintages: dict = Field(default_factory=dict)
    requests: list = Field(default_factory=list)

    @Flow.call
    def __call__(self, context):
        query = context.query
        if context.path == "/fred/series/vintagedates":
            dates = self.vintages.get(query["series_id"], [])
            return HTTPResult(value={"count": len(dates), "vintage_dates": dates[int(query["offset"]) :]}, status_code=200)
        if context.path == "/fred/series":
            return HTTPResult(
                value={"seriess": [{"id": query["series_id"], "title": f"{query['series_id']} title", "notes": "Public domain."}]}, status_code=200
            )
        self.requests.append((query["realtime_start"], query["realtime_end"]))
        observations = self.pages[(query["series_id"], query["realtime_start"])]
        offset = int(query["offset"])
        page = observations[offset : offset + 2]
        return HTTPResult(value={"count": len(observations), "offset": offset, "observations": page}, status_code=200)


def _observation(day, value, start, end="9999-12-31"):
    return {"date": day, "value": value, "realtime_start": start, "realtime_end": end}


def test_fred_capture_pages_observations_and_keeps_metadata_only_series(tmp_path):
    output = DatasetDefinition(name="fred", key_template="raw/fred/{date}.jsonl.gz", store=LocalFileOutput(path=tmp_path), format="jsonl.gz")
    observations = [
        _observation("2024-01-01", "1.0", "2024-02-01", "2024-02-28"),
        _observation("2024-01-01", "1.1", "2024-02-29"),
        _observation("2024-02-01", ".", "2024-03-01"),
    ]
    model = FREDCaptureModel(
        http_model=FakeFRED(pages={("PAYEMS", "2021-10-11"): observations}, vintages={"PAYEMS": ["2024-02-01", "2024-02-29", "2024-03-01"]}),
        series=["PAYEMS"],
        metadata_only=["UMCSENT"],
        observation_start=date(2021, 10, 11),
        output=output,
    )

    result = model(date(2026, 10, 27)).value
    rows = {row["series_id"]: row for row in map(json.loads, gzip.decompress(output.read_bytes(date(2026, 10, 27))).splitlines())}

    assert (result["status"], result["series_count"], result["observation_count"]) == ("written", 2, 3)
    assert rows["PAYEMS"]["observations"] == observations
    assert rows["UMCSENT"]["observations"] is None and rows["UMCSENT"]["metadata"]["notes"] == "Public domain."
    daily = model.model_copy(update={"realtime_lookback_days": 7, "http_model": FakeFRED(pages={("PAYEMS", "2026-10-20"): []})})
    assert daily.model_copy(update={"explain": True})(date(2026, 10, 27)).value["realtime_start"] == "2026-10-20"
    assert model(date(2026, 10, 27)).value["status"] == "exists"


def test_fred_observations_merge_baseline_and_daily_captures_into_vintages(tmp_path):
    store = LocalFileOutput(path=tmp_path)
    baseline = DatasetDefinition(name="base", key_template="raw/base/{date}.jsonl.gz", store=store, format="jsonl.gz")
    daily = DatasetDefinition(name="daily", key_template="raw/daily/{date}.jsonl.gz", store=store, format="jsonl.gz")
    output = DatasetDefinition(name="obs", key_template="curated/fred/latest.parquet", store=store)

    def write(dataset, day, observations):
        row = {"series_id": "PAYEMS", "observations": observations}
        dataset.write_bytes(day, gzip.compress(json.dumps(row).encode() + b"\n"))

    write(baseline, date(2026, 10, 20), [_observation("2026-09-01", "100", "2026-10-03"), _observation("2026-08-01", ".", "2026-09-05")])
    # FRED reports each value from the start of the requested real-time window, so daily captures (a 7-day window) see
    # vintages that began earlier as starting on the window's first day. The 2026-11-07 release revises September,
    # closing the vintage the baseline saw as current.
    write(
        daily,
        date(2026, 11, 7),
        [
            _observation("2026-08-01", ".", "2026-10-31"),
            _observation("2026-09-01", "100", "2026-10-31", "2026-11-06"),
            _observation("2026-09-01", "101", "2026-11-07"),
        ],
    )
    write(
        daily,
        date(2026, 11, 8),
        [
            _observation("2026-08-01", ".", "2026-11-01"),
            _observation("2026-09-01", "100", "2026-11-01", "2026-11-06"),
            _observation("2026-09-01", "101", "2026-11-07"),
        ],
    )

    result = FREDObservationsModel(baseline=baseline, daily=daily, output=output)(date(2026, 11, 8)).value
    frame = output.read_frame(date(2026, 11, 8))

    assert (result["status"], result["row_count"], result["capture_count"]) == ("written", 3, 3)
    assert frame.select("date", "value", "valid_from", "valid_to").rows() == [
        (date(2026, 8, 1), None, date(2026, 9, 5), None),
        (date(2026, 9, 1), 100.0, date(2026, 10, 3), date(2026, 11, 6)),
        (date(2026, 9, 1), 101.0, date(2026, 11, 7), None),
    ]
    assert FREDObservationsModel(baseline=baseline, output=output, overwrite_output=True)(date(2026, 10, 1)).value["status"] == "no_baseline"


def test_fred_observations_close_a_vintage_when_the_next_one_starts(tmp_path):
    store = LocalFileOutput(path=tmp_path)
    baseline = DatasetDefinition(name="base", key_template="raw/base/{date}.jsonl.gz", store=store, format="jsonl.gz")
    daily = DatasetDefinition(name="daily", key_template="raw/daily/{date}.jsonl.gz", store=store, format="jsonl.gz")
    output = DatasetDefinition(name="obs", key_template="curated/fred/latest.parquet", store=store)
    baseline.write_bytes(
        date(2026, 10, 20),
        gzip.compress(json.dumps({"series_id": "PAYEMS", "observations": [_observation("2026-09-01", "100", "2026-10-03")]}).encode()),
    )
    # Captures missed the revision's first week, so none reports the old vintage closing.
    daily.write_bytes(
        date(2026, 11, 20),
        gzip.compress(json.dumps({"series_id": "PAYEMS", "observations": [_observation("2026-09-01", "101", "2026-11-13")]}).encode()),
    )

    FREDObservationsModel(baseline=baseline, daily=daily, output=output)(date(2026, 11, 20))

    assert output.read_frame(date(2026, 11, 20)).select("value", "valid_from", "valid_to").rows() == [
        (100.0, date(2026, 10, 3), date(2026, 11, 12)),
        (101.0, date(2026, 11, 13), None),
    ]


def test_fred_capture_surfaces_fred_error_messages(tmp_path):
    import pytest

    class RejectingFRED(FREDHTTPModel):
        @Flow.call
        def __call__(self, context):
            assert 400 in self.accepted_status_codes
            return HTTPResult(value={"error_code": 400, "error_message": "Bad Request. Too many vintage dates."}, status_code=400)

    output = DatasetDefinition(name="fred", key_template="raw/fred/{date}.jsonl.gz", store=LocalFileOutput(path=tmp_path), format="jsonl.gz")
    model = FREDCaptureModel(http_model=RejectingFRED(), series=["DFF"], observation_start=date(2021, 10, 11), output=output)

    with pytest.raises(RuntimeError, match="DFF: Bad Request. Too many vintage dates."):
        model(date(2026, 10, 27))


def test_fred_baseline_splits_long_vintage_histories_into_contiguous_windows(tmp_path, monkeypatch):
    from finance_etl.providers import fred

    monkeypatch.setattr(fred, "_VINTAGES_PER_REQUEST", 2)
    output = DatasetDefinition(name="fred", key_template="raw/fred/{date}.jsonl.gz", store=LocalFileOutput(path=tmp_path), format="jsonl.gz")
    http = FakeFRED(
        vintages={"DFF": ["2021-10-12", "2021-10-13", "2021-10-14", "2021-10-18", "2021-10-19"]},
        pages={
            ("DFF", "2021-10-11"): [_observation("2021-10-11", "0.08", "2021-10-12", "2021-10-13")],
            ("DFF", "2021-10-14"): [],
            ("DFF", "2021-10-19"): [],
        },
    )
    model = FREDCaptureModel(http_model=http, series=["DFF"], observation_start=date(2021, 10, 11), output=output)

    assert model(date(2026, 10, 27)).value["observation_count"] == 1
    # Each window ends the day before the next window's first vintage; the last stays open.
    assert http.requests == [("2021-10-11", "2021-10-13"), ("2021-10-14", "2021-10-18"), ("2021-10-19", "9999-12-31")]


def test_fred_observations_check_fails_on_overlapping_vintages(tmp_path):
    import polars as pl
    import pytest

    output = DatasetDefinition(name="obs", key_template="curated/fred/latest.parquet", store=LocalFileOutput(path=tmp_path))
    check = FREDObservationsCheckModel(observations=output)
    rows = {
        "series_id": ["PAYEMS", "PAYEMS", "UNRATE"],
        "date": [date(2026, 9, 1)] * 3,
        "value": [100.0, 101.0, 4.1],
        "valid_from": [date(2026, 10, 3), date(2026, 11, 7), date(2026, 10, 3)],
        "valid_to": [date(2026, 11, 6), None, None],
    }
    output.write_frame(date(2026, 11, 8), pl.DataFrame(rows))

    assert check(date(2026, 11, 8)).value | {"overlaps": []} == {
        "dataset": "obs",
        "date": "2026-11-08",
        "row_count": 3,
        "series_count": 2,
        "overlap_count": 0,
        "overlaps": [],
        "status": "ok",
    }
    # The baseline row left open after a revision overlaps the revised vintage.
    output.write_frame(date(2026, 11, 8), pl.DataFrame(rows | {"valid_to": [None, None, None]}), overwrite=True)
    with pytest.raises(RuntimeError, match="1 overlapping vintage"):
        check(date(2026, 11, 8))
