"""Table layout shared by all platforms.

Two main tables, the same for every ad platform:

- ``ads_analytic``: metric rows (Stream performance today; other platforms' reports later);
- ``ads_metadata``: current state of campaigns, ad groups, targets and other documents, with
  ``ads_metadata_history`` keeping every version seen.

``ads_analytic`` has no configured record key. Column names say what a column is:

- ``metric_*``: metrics; a row with every metric null is a delete marker;
- ``meta_*``: delivery bookkeeping (subscription, version, source object);
- ``dimensions_key``, ``is_deleted``, ``received_at``: added by the merge;
- every other column is a dimension, and all dimensions together are the record key.

``dimensions_key`` is an MD5 of the non-null dimension values (``name=value``, sorted by name).
Null values are skipped, so adding a new column later does not change the keys of existing rows.
Unknown delivered columns are added to the table on first sight and become dimensions (or
metrics, if named ``metric.*``) automatically.

Delivered names use dots (``campaign.id``); columns are snake_case (``campaign_id``) because
PyIceberg treats dots as nested-field paths.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

import pyarrow as pa

S, I, D = pa.string(), pa.int64(), pa.float64()
TS = pa.timestamp("us", tz="UTC")

ANALYTIC_TABLE = "ads_analytic"
METADATA_TABLE = "ads_metadata"
METADATA_HISTORY_TABLE = "ads_metadata_history"

# Stream delivery fields with fixed column names; everything else goes through ``to_column``.
RENAMES = {
    "streamSubscription.id": "meta_subscription_id",
    "streamDataset.id": "dataset",
    "streamBatch.version": "meta_version",
}
SYSTEM_COLUMNS = ("dimensions_key", "is_deleted", "received_at")
PARTITION_COLUMNS = ("dataset", "date_value")
VERSION_COLUMN = "meta_version"


def to_column(delivered: str) -> str:
    """``advertiserAccount.id`` -> ``advertiser_account_id``; Stream bookkeeping -> ``meta_*``."""
    if delivered in RENAMES:
        return RENAMES[delivered]
    s = delivered.replace(".", "_")
    s = re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", s)
    return s.lower()


def is_metric(column: str) -> bool:
    return column.startswith("metric_")


def is_dimension(column: str) -> bool:
    return not (column.startswith(("meta_", "metric_")) or column in SYSTEM_COLUMNS)


def dimension_columns(columns) -> list[str]:
    return sorted(c for c in columns if is_dimension(c))


@dataclass(frozen=True)
class Field:
    delivered: str
    type: pa.DataType
    role: str  # "meta" | "dim" | "metric"

    @property
    def column(self) -> str:
        return to_column(self.delivered)


@dataclass(frozen=True)
class Dataset:
    """A delivered dataset: its known fields (types for the first table version)."""

    dataset_id: str
    fields: tuple[Field, ...]
    restatement_days: int = 70

    def by_role(self, role: str) -> list[Field]:
        return [f for f in self.fields if f.role == role]

    @property
    def dimension_columns(self) -> list[str]:
        return dimension_columns(f.column for f in self.fields)

    @property
    def metric_columns(self) -> list[str]:
        return [f.column for f in self.by_role("metric")]

    def delivered_schema(self) -> pa.Schema:
        return pa.schema([pa.field(f.delivered, f.type) for f in self.fields])


def analytic_schema(columns: pa.Schema) -> pa.Schema:
    """Table schema for delivered columns (already snake_case): system columns around them."""
    by_name = {f.name: f for f in columns}
    dims = [by_name[c] for c in dimension_columns(by_name) if c not in ("platform", "dataset")]
    return pa.schema(
        [pa.field("dimensions_key", S), pa.field("platform", S), pa.field("dataset", S)]
        + dims
        + [f for f in columns if is_metric(f.name)]
        + [pa.field("is_deleted", pa.bool_())]
        + [f for f in columns if f.name.startswith("meta_")]
        + [pa.field("meta_source_uri", S), pa.field("received_at", TS)]
    )


PERFORMANCE = Dataset(
    dataset_id="ads-performance-v1",
    fields=(
        Field("streamSubscription.id", S, "meta"),
        Field("streamDataset.id", S, "dim"),
        Field("streamBatch.version", I, "meta"),
        # dimensions (a subset of the 55 delivered key dimensions)
        Field("date.value", S, "dim"),
        Field("hour.value", I, "dim"),
        Field("timeZone.value", S, "dim"),
        Field("advertiserAccount.id", S, "dim"),
        Field("advertiserAccountAlternateDspAdvertiserId.value", S, "dim"),
        Field("adProduct.value", S, "dim"),
        Field("budgetCurrency.value", S, "dim"),
        Field("campaign.id", S, "dim"),
        Field("flight.id", S, "dim"),
        Field("adGroup.id", S, "dim"),
        Field("ad.id", S, "dim"),
        Field("adGroupTarget.id", S, "dim"),
        Field("supplySource.name", S, "dim"),
        Field("deviceType.value", S, "dim"),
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

# Metadata documents (campaigns, flights, ad groups, targets, ...). ``payload`` comes from the
# platform's main source (Stream for Amazon Ads); ``payload_api`` from API reads, which fill the
# gaps, and for some platforms are the only source. Payloads are raw JSON.
DOC_TYPES = ("campaign", "flight", "ad_group", "target")
METADATA_KEY = ["platform", "doc_type", "doc_id"]

METADATA_SCHEMA = pa.schema(
    [
        pa.field("platform", S),
        pa.field("doc_type", S),
        pa.field("doc_id", S),
        pa.field("advertiser_id", S),
        pa.field("parent_id", S),
        pa.field("payload", S),
        pa.field("payload_source", S),  # e.g. "stream"
        pa.field("payload_version", I),
        pa.field("payload_api", S),
        pa.field("payload_api_version", I),  # epoch ms of the API read
        pa.field("received_at", TS),
    ]
)

METADATA_HISTORY_SCHEMA = pa.schema(
    [
        pa.field("platform", S),
        pa.field("doc_type", S),
        pa.field("doc_id", S),
        pa.field("advertiser_id", S),
        pa.field("source", S),  # "stream" | "api" | ...
        pa.field("version", I),
        pa.field("payload", S),
        pa.field("meta_source_uri", S),
        pa.field("received_at", TS),
    ]
)

INGEST_FILES_SCHEMA = pa.schema(
    [
        pa.field("uri", S),
        pa.field("dataset_id", S),
        pa.field("batch_version", I),
        pa.field("rows", I),
        pa.field("ingested_at", TS),
    ]
)
