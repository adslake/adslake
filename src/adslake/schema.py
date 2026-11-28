"""Dataset definitions.

Column names as delivered by Stream use dots (``campaign.id``); in Iceberg we store them in
snake_case (``campaign_id``) because PyIceberg treats dots as nested-field paths.

The performance definition below is a *subset* of ``ads-performance-v1`` that is enough for a DSP
demo. A production deployment derives the full definition (all 55 key dimensions) from a schema
file, because dropping a key dimension silently merges distinct rows.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import pyarrow as pa


def to_column(delivered: str) -> str:
    """``advertiserAccount.id`` -> ``advertiser_account_id``."""
    s = delivered.replace(".", "_")
    s = re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", s)
    return s.lower()


@dataclass(frozen=True)
class Field:
    delivered: str
    type: pa.DataType
    role: str  # "meta" | "key" | "attr" | "metric"

    @property
    def column(self) -> str:
        return to_column(self.delivered)


@dataclass(frozen=True)
class PerformanceDataset:
    dataset_id: str
    fields: tuple[Field, ...]
    version_column: str = "stream_batch_version"
    partition_columns: tuple[str, ...] = ("date_value", "advertiser_account_id")
    restatement_days: int = 70

    def by_role(self, role: str) -> list[Field]:
        return [f for f in self.fields if f.role == role]

    @property
    def key_columns(self) -> list[str]:
        return [f.column for f in self.by_role("key")]

    @property
    def metric_columns(self) -> list[str]:
        return [f.column for f in self.by_role("metric")]

    def delivered_schema(self) -> pa.Schema:
        return pa.schema([pa.field(f.delivered, f.type) for f in self.fields])

    def table_schema(self) -> pa.Schema:
        cols = [pa.field(f.column, f.type) for f in self.fields]
        cols += [
            pa.field("is_deleted", pa.bool_()),
            pa.field("source_uri", pa.string()),
            pa.field("merged_at", pa.timestamp("us", tz="UTC")),
        ]
        return pa.schema(cols)


S, I, D = pa.string(), pa.int64(), pa.float64()

PERFORMANCE = PerformanceDataset(
    dataset_id="ads-performance-v1",
    fields=(
        Field("streamSubscription.id", S, "meta"),
        Field("streamDataset.id", S, "meta"),
        Field("streamBatch.version", I, "meta"),
        # record key (subset of the 55 delivered key dimensions)
        Field("date.value", S, "key"),
        Field("hour.value", I, "key"),
        Field("timeZone.value", S, "key"),
        Field("advertiserAccount.id", S, "key"),
        Field("adProduct.value", S, "key"),
        Field("budgetCurrency.value", S, "key"),
        Field("campaign.id", S, "key"),
        Field("flight.id", S, "key"),
        Field("adGroup.id", S, "key"),
        Field("ad.id", S, "key"),
        Field("adGroupTarget.id", S, "key"),
        Field("supplySource.name", S, "key"),
        Field("deviceType.value", S, "key"),
        # attributes: delivered, not part of the key
        Field("advertiserAccountAlternateDspAdvertiserId.value", S, "attr"),
        # metrics: all null on a row = delete marker
        Field("metric.impressions", I, "metric"),
        Field("metric.viewableImpressions", I, "metric"),
        Field("metric.clicks", I, "metric"),
        Field("metric.totalCost", D, "metric"),
        Field("metric.supplyCost", D, "metric"),
        Field("metric.totalFees", D, "metric"),
        Field("metric.purchases", I, "metric"),
        Field("metric.sales", D, "metric"),
        Field("metric.unitsSold", I, "metric"),
    ),
)

# Entity (metadata) storage. Stream v2 metadata datasets are not publicly documented yet, so the
# payload is kept as raw JSON next to a few typed columns we need for joins.
ENTITY_TYPES = ("campaign", "flight", "ad_group", "target")

ENTITIES_SCHEMA = pa.schema(
    [
        pa.field("entity_type", S),
        pa.field("entity_id", S),
        pa.field("advertiser_id", S),
        pa.field("parent_id", S),
        pa.field("stream_version", I),
        pa.field("stream_payload", S),
        pa.field("api_fetched_at", pa.timestamp("us", tz="UTC")),
        pa.field("api_payload", S),
        pa.field("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)

ENTITY_HISTORY_SCHEMA = pa.schema(
    [
        pa.field("entity_type", S),
        pa.field("entity_id", S),
        pa.field("advertiser_id", S),
        pa.field("source", S),  # "stream" | "api"
        pa.field("version", I),
        pa.field("payload", S),
        pa.field("source_uri", S),
        pa.field("recorded_at", pa.timestamp("us", tz="UTC")),
    ]
)

INGEST_FILES_SCHEMA = pa.schema(
    [
        pa.field("uri", S),
        pa.field("dataset_id", S),
        pa.field("batch_version", I),
        pa.field("rows", I),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass
class EntityRecord:
    entity_type: str
    entity_id: str
    advertiser_id: str
    parent_id: str | None
    version: int
    payload: dict = field(default_factory=dict)
