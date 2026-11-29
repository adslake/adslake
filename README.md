# AdsLake core

[![tests](https://github.com/adslake/adslake/actions/workflows/test.yml/badge.svg)](https://github.com/adslake/adslake/actions/workflows/test.yml)

Loads Amazon Marketing Stream v2 data into Apache Iceberg tables and joins campaign names and
budgets onto it. Works for Amazon DSP and Sponsored Products.

Stream v2 writes Parquet files to your S3 bucket and sends an SQS message for each delivery. What
you get is a log of changes, not a table. The same object can arrive twice, Amazon restates numbers
up to 70 days back, deletes come as rows with empty metrics, and newer versions sometimes arrive
before older ones. On top of that, the metadata feed only has entities that changed after you
subscribed, so most campaigns show up as bare ids until something edits them.

This repo is our take on that merge. It is small on purpose: one Python package, a synthetic data
generator, and tests that compare the merged result with what the generator says it should be.

## Quick start

```bash
git clone https://github.com/adslake/adslake && cd adslake
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/adslake demo
.venv/bin/adslake query --out ./adslake-demo "select * from flight_pacing"
.venv/bin/pytest -q
```

Everything runs locally: PyIceberg with a SQLite catalog, DuckDB for queries. You don't need an AWS
account or real Stream data. The demo generates ten days of deliveries for three advertisers (two
on DSP, one on Sponsored Products), merges them, fills metadata gaps from a fake Ads API and prints
a few reports.

## How the merge works

- There is no configured record key. Columns named `metric_*` are metrics, `meta_*` are delivery
  bookkeeping, and every other column is a dimension. All dimensions together are the key, stored
  as `dimensions_key` (an MD5 of the non-null values). For each key, the row with the highest
  `meta_version` (Stream's batch version) wins, whatever order the files arrived in.
- A delivered column we haven't seen before is added to the table and becomes part of the key.
  Null values are left out of the hash, so existing rows keep their keys.
- A row where every metric is null is a delete. We keep it as a tombstone (`is_deleted = true`) so
  that an older version arriving later can't bring the row back.
- A ledger of merged S3 objects lets repeated notifications be skipped. If the ledger write is lost
  after a crash, merging the same object again changes nothing, because of the version rule.
- Each run rewrites only the partitions it touches (dataset × date).
- Metadata documents keep the main payload (Stream for Amazon Ads) in `payload` and the API
  payload in `payload_api`; the views read whichever is newer. For platforms with no feed, only
  `payload_api` is filled.
  The `missing_metadata` view lists ids that appear in performance data but have no metadata yet,
  and the bootstrap step fetches just those from the API.

## Tables and views

The tables are the same for every ad platform:

- `ads_analytic`: merged metric rows of all datasets, tombstones included;
- `ads_metadata`: current state of campaigns, flights, ad groups and targets (`doc_type`, `doc_id`);
- `ads_metadata_history`: every document version we have seen;
- `ingest_files`: the ledger.

`performance` is a view over `ads_analytic`: live rows of the Stream `ads-performance-v1` dataset.

Views:

- `campaign_daily`: spend, clicks, sales and ROAS by campaign and day, DSP and SP together.
- `flight_pacing`: DSP spend against each flight budget.
- `campaign_budget_daily`: Sponsored Products spend against the daily campaign budget.
- `target_daily`: keywords and targets with match type and ACOS.
- `freshness` and `missing_metadata`: the last delivered hour per advertiser, and ids still missing
  metadata.

Days are in the advertiser's time zone, as Stream delivers them. Budget views use the current
budget; older values are in `ads_metadata_history`.

## Limitations

This is an early version. Amazon hasn't published the Stream v2 metadata datasets yet, so the
metadata layout here is our best guess and uses field names from the public Ads API.

In AWS the same library runs as a scheduled job in your own account; the design is in
[docs/architecture.md](docs/architecture.md).

Written from the public Amazon Ads documentation and Amazon's MIT-0 Stream reference application
(we used it for data semantics; the code is our own). Not affiliated with Amazon.

## License

Apache-2.0, see [LICENSE](LICENSE).
