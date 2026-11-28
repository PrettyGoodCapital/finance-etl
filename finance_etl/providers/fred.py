import gzip
import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

from ccflow import CallableModel, DateContext, Flow, GenericResult
from ccflow_etl import APITokenCredentials, DatasetDefinition, ExecutionPolicy
from ccflow_http import HTTPModel, HTTPRequest, HTTPRequestContext, HTTPRetryPolicy, RedactionPolicy
from ccflow_http.base import HTTPContext
from pydantic import Field

__all__ = (
    "FREDCaptureModel",
    "FREDCredentials",
    "FREDHTTPModel",
    "FREDObservationsCheckModel",
    "FREDObservationsModel",
)

# FRED allows 120 requests a minute per API key.
_DEFAULT_FRED_POLICY = ExecutionPolicy(min_interval_seconds=0.6)
# The latest real-time date FRED accepts, meaning the vintage is still current.
_REALTIME_END = date(9999, 12, 31)
_PAGE_LIMIT = 100000
# FRED rejects observation requests whose real-time range spans too many vintage dates, so long histories are split.
_VINTAGES_PER_REQUEST = 1000


class FREDCredentials(APITokenCredentials):
    token_env: str | None = "FRED_API_KEY"


class FREDHTTPModel(HTTPModel):
    """GET a FRED API path with the API key and ``file_type=json`` added to the query."""

    base_url: str = "https://api.stlouisfed.org"
    path: str = "/fred/series"
    credentials: FREDCredentials = Field(default_factory=FREDCredentials)
    execution_policy: ExecutionPolicy | None = Field(default_factory=lambda: _DEFAULT_FRED_POLICY.model_copy())
    retry_policy: HTTPRetryPolicy | None = Field(
        default_factory=lambda: HTTPRetryPolicy(max_attempts=6, retry_status_codes=[429, 500, 502, 503, 504])
    )
    redaction: RedactionPolicy = Field(default_factory=lambda: RedactionPolicy().with_names("api_key"))

    def build_request(self, context: HTTPContext | None = None) -> HTTPRequest:
        request = super().build_request(context or HTTPRequestContext())
        query = {**request.params, "file_type": "json"}
        token = self.credentials.resolved_token()
        if token:
            query["api_key"] = token
        return request.model_copy(update={"params": query})


class FREDCaptureModel(CallableModel):
    """Capture FRED series metadata and observation vintages for a capture date, one JSONL bundle per date.

    Each row holds one series: its ``/fred/series`` metadata (including notes, where copyright terms appear) and, for
    series in ``series``, every observation whose vintage began on or after the requested real-time start. With
    ``realtime_lookback_days`` unset the capture requests every vintage since ``observation_start`` (a baseline); otherwise it requests vintages
    that began within that many days of the capture date, which a daily run uses to pick up new releases and
    revisions. Series in ``metadata_only`` get metadata alone, for reviewing their terms before capture.
    """

    http_model: FREDHTTPModel = Field(default_factory=FREDHTTPModel)
    series: list[str] = Field(default_factory=list, description="Series to capture with observations.")
    metadata_only: list[str] = Field(default_factory=list, description="Series to capture metadata for, without observations.")
    observation_start: date = Field(description="Earliest observation date to request.")
    realtime_lookback_days: int | None = Field(
        default=None, ge=1, description="Vintages that began this many days before the capture date; every vintage when unset."
    )
    output: DatasetDefinition
    explain: bool = False
    overwrite_output: bool = False

    @property
    def context_type(self) -> type[DateContext]:
        return DateContext

    @property
    def result_type(self) -> type[GenericResult]:
        return GenericResult

    def _get(self, path: str, query: dict[str, Any]) -> Any:
        http_model = self.http_model.model_copy(update={"accepted_status_codes": [400]})
        result = http_model(HTTPRequestContext(path=path, query={key: str(value) for key, value in query.items()}))
        if result.status_code == 400:
            # FRED explains a rejected request in error_message; surface it with the series.
            message = (result.value.get("error_message") if isinstance(result.value, dict) else None) or str(result.value)[:500]
            raise RuntimeError(f"FRED rejected {path} for {query.get('series_id')}: {message}")
        return result.value

    def _metadata(self, series_id: str) -> dict[str, Any]:
        payload = self._get("/fred/series", {"series_id": series_id})
        series = payload.get("seriess") if isinstance(payload, dict) else None
        return series[0] if series else {}

    def _vintage_dates(self, series_id: str, realtime_start: date) -> list[date]:
        dates: list[date] = []
        offset = 0
        while True:
            payload = self._get(
                "/fred/series/vintagedates", {"series_id": series_id, "realtime_start": realtime_start.isoformat(), "limit": 10000, "offset": offset}
            )
            page = payload.get("vintage_dates", []) if isinstance(payload, dict) else []
            dates.extend(date.fromisoformat(value) for value in page)
            offset += len(page)
            if not page or offset >= int(payload.get("count", 0)):
                return dates

    def _observation_pages(self, series_id: str, realtime_start: date, realtime_end: date) -> list[dict[str, Any]]:
        observations: list[dict[str, Any]] = []
        offset = 0
        while True:
            payload = self._get(
                "/fred/series/observations",
                {
                    "series_id": series_id,
                    "observation_start": self.observation_start.isoformat(),
                    "realtime_start": realtime_start.isoformat(),
                    "realtime_end": realtime_end.isoformat(),
                    "limit": _PAGE_LIMIT,
                    "offset": offset,
                },
            )
            page = payload.get("observations", []) if isinstance(payload, dict) else []
            observations.extend(page)
            offset += len(page)
            if not page or offset >= int(payload.get("count", 0)):
                return observations

    def _observations(self, series_id: str, realtime_start: date) -> list[dict[str, Any]]:
        """Observations whose vintage began on or after ``realtime_start``, split into requests of bounded vintage count.

        Each request ends the day before the next one's first vintage, so the windows cover the whole range.
        """
        vintages = self._vintage_dates(series_id, realtime_start) if self.realtime_lookback_days is None else []
        if len(vintages) <= _VINTAGES_PER_REQUEST:
            return self._observation_pages(series_id, realtime_start, _REALTIME_END)
        chunks = [vintages[start : start + _VINTAGES_PER_REQUEST] for start in range(0, len(vintages), _VINTAGES_PER_REQUEST)]
        observations = []
        for index, chunk in enumerate(chunks):
            end = chunks[index + 1][0] - timedelta(days=1) if index + 1 < len(chunks) else _REALTIME_END
            observations.extend(self._observation_pages(series_id, realtime_start if index == 0 else chunk[0], end))
        return observations

    def _realtime_start(self, value: date) -> date:
        # A baseline starts at the earliest observation requested: no vintage before it can hold those observations.
        return value - timedelta(days=self.realtime_lookback_days) if self.realtime_lookback_days else self.observation_start

    @Flow.call
    def __call__(self, context: DateContext) -> GenericResult:
        realtime_start = self._realtime_start(context.date)
        plan = {
            **self.output.plan(context.date),
            "series_count": len(self.series),
            "metadata_only_count": len(self.metadata_only),
            "realtime_start": realtime_start.isoformat(),
            "observation_start": self.observation_start.isoformat(),
        }
        if self.explain:
            return GenericResult(value={**plan, "status": "planned", "will_call_network": False})
        if not self.overwrite_output and self.output.exists(context.date):
            return GenericResult(value={**plan, "status": "exists"})
        captured_at = datetime.now(UTC).isoformat()
        rows = []
        for series_id in [*self.series, *self.metadata_only]:
            observations = self._observations(series_id, realtime_start) if series_id in self.series else None
            rows.append(
                {
                    "series_id": series_id,
                    "captured_at": captured_at,
                    "realtime_start": realtime_start.isoformat(),
                    "metadata": self._metadata(series_id),
                    "observations": observations,
                }
            )
        payload = gzip.compress(b"".join(json.dumps(row, sort_keys=True, separators=(",", ":")).encode() + b"\n" for row in rows))
        observation_count = sum(len(row["observations"] or []) for row in rows)
        metadata = {"series_count": len(rows), "observation_count": observation_count, "realtime_start": realtime_start.isoformat()}
        writes = self.output.write_bytes(context.date, payload, metadata=metadata, overwrite=self.overwrite_output)
        return GenericResult(value={**plan, "status": "written", **metadata, "output_writes": writes})


class FREDObservationsModel(CallableModel):
    """Build one point-in-time table of FRED observations from a baseline capture and the daily captures after it.

    Each row is a value of a series for an observation date during one vintage: ``valid_from`` and ``valid_to`` are
    FRED's real-time start and end (the dates the value was the latest published), with ``valid_to`` open for current
    values. Rows seen in several captures are kept once, preferring the latest capture, so a value whose vintage
    closed after the baseline gets its end date.
    """

    baseline: DatasetDefinition = Field(description="Full-history captures, partitioned by capture date.")
    daily: DatasetDefinition | None = Field(default=None, description="Daily captures of recent vintages, partitioned by capture date.")
    output: DatasetDefinition = Field(description="One current table (a key without a date).")
    lookback_days: int = Field(default=3660, ge=1, description="How far back to look for a baseline capture on or before the date.")
    explain: bool = False
    overwrite_output: bool = False

    @property
    def context_type(self) -> type[DateContext]:
        return DateContext

    @property
    def result_type(self) -> type[GenericResult]:
        return GenericResult

    def _baseline(self, value: date) -> date | None:
        dates = self.baseline.partitions(value - timedelta(days=self.lookback_days), value)
        return next((day for day in reversed(dates) if self.baseline.exists(day)), None)

    @staticmethod
    def _rows(dataset: DatasetDefinition, value: date) -> Any:
        import polars as pl

        observation = pl.Struct({"date": pl.String, "value": pl.String, "realtime_start": pl.String, "realtime_end": pl.String})
        captures = pl.read_ndjson(gzip.decompress(dataset.read_bytes(value)), schema={"series_id": pl.String, "observations": pl.List(observation)})
        return (
            captures.explode("observations")
            .drop_nulls("observations")
            .unnest("observations")
            .select(
                "series_id",
                "date",
                pl.col("realtime_start").alias("valid_from"),
                pl.col("realtime_end").alias("valid_to"),
                pl.col("value").alias("raw_value"),
                pl.lit(value.isoformat()).alias("captured"),
            )
        )

    @Flow.call
    def __call__(self, context: DateContext) -> GenericResult:
        import polars as pl

        plan = {**self.output.plan(context.date), "baseline": self.baseline.name}
        if self.explain:
            return GenericResult(value={**plan, "status": "planned"})
        if not self.overwrite_output and self.output.exists(context.date):
            return GenericResult(value={**plan, "status": "exists"})
        baseline = self._baseline(context.date)
        if baseline is None:
            return GenericResult(value={**plan, "status": "no_baseline"})
        frames = [self._rows(self.baseline, baseline)]
        captures = [baseline.isoformat()]
        if self.daily is not None:
            for day in self.daily.partitions(baseline + timedelta(days=1), context.date):
                if self.daily.exists(day):
                    frames.append(self._rows(self.daily, day))
                    captures.append(day.isoformat())
        observation = ["series_id", "date"]
        end = pl.col("valid_to").str.to_date()
        frame = (
            pl.concat(frames)
            .sort("captured")
            .unique([*observation, "valid_from"], keep="last", maintain_order=True)
            .with_columns(pl.col("valid_from").str.to_date(), pl.when(end == _REALTIME_END).then(None).otherwise(end).alias("valid_to"))
            .sort(*observation, "valid_from")
            # FRED reports a vintage that began before a capture's real-time window as starting on the window's first
            # day, so each daily capture repeats current values with a later start. Consecutive rows with the same value
            # are one vintage: it starts at the earliest start and ends where the latest capture says it ends.
            .with_columns(
                (pl.col("raw_value") != pl.col("raw_value").shift(1)).over(observation).fill_null(True).cum_sum().over(observation).alias("vintage")
            )
            .group_by(*observation, "vintage")
            .agg(pl.col("valid_from").min(), pl.col("raw_value").first(), pl.col("valid_to").sort_by("captured").last())
            .sort(*observation, "valid_from")
            # A vintage ends the day before the next one starts, even when no capture saw it close.
            .with_columns(pl.coalesce((pl.col("valid_from").shift(-1) - pl.duration(days=1)).over(observation), "valid_to").alias("valid_to"))
            .select(
                "series_id",
                pl.col("date").str.to_date(),
                # FRED marks missing values with ".".
                pl.col("raw_value").replace(".", None).cast(pl.Float64).alias("value"),
                "valid_from",
                "valid_to",
            )
        )
        lineage = {
            "sources": {"baseline": self.baseline.uri(baseline), "daily": captures[1:]},
            "quality": {"row_count": frame.height, "series_count": frame["series_id"].n_unique(), "capture_count": len(captures)},
        }
        writes = self.output.write_frame(context.date, frame, lineage=lineage, overwrite=self.overwrite_output)
        return GenericResult(
            value={**plan, "status": "written", "baseline_date": baseline.isoformat(), **lineage["quality"], "output_writes": writes}
        )


class FREDObservationsCheckModel(CallableModel):
    """Check that each observation in a FRED vintage table has one value on any date.

    Fails when two vintages of a series' observation overlap: a vintage still open, or ending on or after the next one
    starts. ``fred_as_of`` would return both values for that observation.
    """

    observations: DatasetDefinition = Field(description="The vintage table, as written by FREDObservationsModel.")
    max_listed: int = Field(default=20, ge=0, description="Overlapping vintages listed in the result.")
    explain: bool = False

    @property
    def context_type(self) -> type[DateContext]:
        return DateContext

    @property
    def result_type(self) -> type[GenericResult]:
        return GenericResult

    @Flow.call
    def __call__(self, context: DateContext) -> GenericResult:
        import polars as pl

        plan = {"dataset": self.observations.name, "date": context.date.isoformat()}
        if self.explain:
            return GenericResult(value={**plan, "status": "planned"})
        frame = self.observations.read_frame(context.date)
        observation = ["series_id", "date"]
        following = pl.col("valid_from").shift(-1).over(observation)
        overlaps = (
            frame.sort(*observation, "valid_from")
            .with_columns(following.alias("next_valid_from"))
            .filter(pl.col("next_valid_from").is_not_null() & (pl.col("valid_to").is_null() | (pl.col("valid_to") >= pl.col("next_valid_from"))))
        )
        value = {
            **plan,
            "row_count": frame.height,
            "series_count": frame["series_id"].n_unique(),
            "overlap_count": overlaps.height,
            "overlaps": overlaps.head(self.max_listed).to_dicts(),
            "status": "ok" if overlaps.is_empty() else "overlapping",
        }
        if overlaps.height:
            raise RuntimeError(f"FRED observations check {context.date}: {overlaps.height} overlapping vintage(s), first: {value['overlaps'][:3]}")
        return GenericResult(value=value)
